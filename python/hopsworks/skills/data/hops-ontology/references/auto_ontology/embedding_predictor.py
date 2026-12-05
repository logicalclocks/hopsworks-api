#
#   Copyright 2026 Hopsworks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#
"""Predictor of the ontology systems' CPU embedding deployment (`embedding.mode: deployment`).

A Hopsworks Python predictor serving a sentence-transformers model, such as `intfloat/multilingual-e5-base`, from the deployment's model files.
The KServe wrapper of the deployment's image creates `Predict` once and passes `predict` the `instances` of each request and nothing else of its body, so the input type rides on each instance:

    request:  {"instances": [{"text": "How many orders?", "input_type": "query"}, ...]}
    response: {"predictions": [[0.0123, ...], ...]}

`input_type` is `query` for a search string and `passage` for a stored text.
Each text is embedded behind its type's prefix: `EMBEDDING_QUERY_PREFIX` or `EMBEDDING_PASSAGE_PREFIX` of the deployment's environment, none when set empty, and e5's `query: ` or `passage: ` when unset.
The answer has one L2-normalised vector per instance, in request order.
A malformed instance is answered with HTTP 400.
"""

import asyncio
import glob
import os
import threading

import torch
from sentence_transformers import SentenceTransformer


try:
    from kserve.errors import InvalidInput
except ImportError:  # outside a serving image, where the script is only tried out
    InvalidInput = ValueError

# The e5 models were trained with these prefixes and embed worse without them;
# a deployment created before the variables existed serves e5 and sets none.
PREFIXES = {
    "query": os.environ.get("EMBEDDING_QUERY_PREFIX", "query: "),
    "passage": os.environ.get("EMBEDDING_PASSAGE_PREFIX", "passage: "),
}
# Most texts in a forward pass, sorted by length so that a pass pads little.
BATCH = 32
# Most padded bytes in a pass, its texts times its longest one. A chat question
# waits for the pass in progress, and a pass of this size takes e5-base on
# 2 cores just under a second.
PASS_BYTES = 2048


def _cores():
    """The container's CPU limit; torch otherwise starts a thread per core of the node."""
    try:
        with open("/sys/fs/cgroup/cpu.max") as limit:
            quota, period = limit.read().split()
        if quota != "max":
            return max(1, int(float(quota) / float(period)))
    except (OSError, ValueError):
        pass
    try:
        return len(os.sched_getaffinity(0))
    except AttributeError:  # Linux only, and the script is tried out elsewhere too
        return os.cpu_count() or 1


def _model_directory():
    root = os.environ.get("MODEL_FILES_PATH", "/mnt/models")
    found = sorted(glob.glob(f"{root}/**/modules.json", recursive=True), key=len)
    return os.path.dirname(found[0]) if found else root


def _text(instance):
    if not isinstance(instance, dict) or not isinstance(instance.get("text"), str):
        raise InvalidInput(
            "an instance is {'text': str, 'input_type': 'query' or 'passage'}, "
            f"not {instance!r:.200}"
        )
    input_type = instance.get("input_type")
    prefix = PREFIXES.get(input_type) if isinstance(input_type, str) else None
    if prefix is None:
        raise InvalidInput(
            f"input_type is 'query' or 'passage', not {input_type!r:.50}"
        )
    return prefix + instance["text"]


def _passes(sizes):
    """The texts of each forward pass, as indexes into `sizes` in ascending size: at most BATCH texts whose padded size is within PASS_BYTES, and at least one."""
    order = sorted(range(len(sizes)), key=sizes.__getitem__)
    start = 0
    for end in range(1, len(order) + 1):
        if (
            end == len(order)
            or end - start == BATCH
            or (end - start + 1) * sizes[order[end]] > PASS_BYTES
        ):
            yield order[start:end]
            start = end


class Predict:
    def __init__(self):
        torch.set_num_threads(_cores())
        self.model = SentenceTransformer(_model_directory(), device="cpu")
        # One pass at a time: the passes share the cores, and the tokenizer is
        # not safe across threads. The condition orders the passes; the lock
        # also holds for the pass of a request cancelled while it ran.
        self.turns = asyncio.Condition()
        self.busy = False
        self.short_waiting = 0
        self.encoding = threading.Lock()

    def _pass(self, texts):
        with self.encoding:
            return self.model.encode(
                texts, batch_size=BATCH, normalize_embeddings=True, convert_to_numpy=True
            )

    async def _encode(self, texts, short):
        """One pass; a short request, such as a chat question, goes before the waiting passes of longer ones, such as a build's."""
        async with self.turns:
            if short:
                self.short_waiting += 1
            try:
                await self.turns.wait_for(
                    lambda: not self.busy and (short or not self.short_waiting)
                )
            finally:
                if short:
                    self.short_waiting -= 1
                    # A question cancelled while it waited holds no pass back.
                    self.turns.notify_all()
            self.busy = True
        try:
            # In a thread, so that the server keeps answering its health checks
            # while the pass runs.
            return await asyncio.to_thread(self._pass, texts)
        finally:
            async with self.turns:
                self.busy = False
                self.turns.notify_all()

    async def predict(self, inputs):
        if not isinstance(inputs, list):
            raise InvalidInput("instances is a list")
        texts = [_text(instance) for instance in inputs]
        vectors = [None] * len(texts)
        for part in _passes([len(text.encode()) for text in texts]):
            encoded = await self._encode([texts[i] for i in part], len(texts) <= BATCH)
            for i, vector in zip(part, encoded):
                vectors[i] = vector.tolist()
        return {"predictions": vectors}
