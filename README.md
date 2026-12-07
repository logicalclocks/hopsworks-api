# Repository Coverage

[Full report](https://htmlpreview.github.io/?https://github.com/logicalclocks/hopsworks-api/blob/python-coverage-comment-action-data/htmlcov/index.html)

| Name                                                                             |    Stmts |     Miss |   Cover |   Missing |
|--------------------------------------------------------------------------------- | -------: | -------: | ------: | --------: |
| python/hopsworks/\_\_init\_\_.py                                                 |      259 |       81 |     69% |91-93, 103-105, 157, 160, 163, 172-174, 285, 313, 317, 325, 350, 376-378, 405-410, 424, 454, 460, 470, 472-504, 518, 551-553, 603-620, 631-633, 658-660, 683-685, 696-698, 716, 726 |
| python/hopsworks/\_skill\_catalogue.py                                           |       57 |        3 |     95% | 36-37, 39 |
| python/hopsworks/alert/\_\_init\_\_.py                                           |        6 |        6 |      0% |      5-10 |
| python/hopsworks/alert\_receiver/\_\_init\_\_.py                                 |        6 |        6 |      0% |      5-10 |
| python/hopsworks/app/\_\_init\_\_.py                                             |        2 |        2 |      0% |       5-6 |
| python/hopsworks/cli/\_\_init\_\_.py                                             |        0 |        0 |    100% |           |
| python/hopsworks/cli/\_\_main\_\_.py                                             |        3 |        3 |      0% |       3-7 |
| python/hopsworks/cli/auth.py                                                     |       62 |        2 |     97% |   41, 106 |
| python/hopsworks/cli/commands/\_\_init\_\_.py                                    |        0 |        0 |    100% |           |
| python/hopsworks/cli/commands/admin.py                                           |       72 |        0 |    100% |           |
| python/hopsworks/cli/commands/agent.py                                           |      209 |       41 |     80% |40-41, 72-73, 189-190, 216-217, 242-243, 278-279, 284-285, 288-289, 389-390, 392-393, 395-396, 402-414, 424-425, 427-428, 448, 451-452, 480-481, 532, 551 |
| python/hopsworks/cli/commands/alert.py                                           |      325 |      120 |     63% |68-69, 107-108, 125-126, 129-135, 175-176, 178-179, 202-203, 228-250, 297-312, 340-341, 344-345, 347-348, 363-370, 436-437, 454-455, 457-458, 483-484, 502-509, 537-538, 540-541, 567-575, 607-608, 612-613, 639-647, 675-688, 701-702, 704, 712-719, 724-730, 739, 743, 745 |
| python/hopsworks/cli/commands/analytics.py                                       |      478 |       47 |     90% |175, 196, 208, 245, 299-300, 353, 411, 415, 417, 420, 423, 430, 433, 443, 450, 504, 508, 585-586, 603-604, 718, 722, 872, 890-891, 897-898, 963, 968-969, 985, 1014-1016, 1056-1067 |
| python/hopsworks/cli/commands/app.py                                             |      324 |       32 |     90% |46-47, 134, 177, 182-183, 235-236, 425, 435, 442, 444, 471, 496-497, 561-562, 592-593, 607-608, 634, 641-642, 659-660, 685, 696, 703-704, 708, 723 |
| python/hopsworks/cli/commands/build.py                                           |      486 |      149 |     69% |66-80, 102-110, 114-115, 117, 168, 177, 182-183, 226, 307, 428, 507, 519-536, 540-565, 569-584, 588-603, 613, 619-667, 672, 674, 677-700, 705, 707-719, 722-739, 744-756, 766, 793-799, 807, 853, 963-964, 976 |
| python/hopsworks/cli/commands/context.py                                         |       85 |       24 |     72% |113, 125-132, 135-138, 141-146, 149-156, 181, 225-226 |
| python/hopsworks/cli/commands/datasource.py                                      |     1082 |      137 |     87% |88-89, 131-146, 150, 205, 420, 540, 686, 828-829, 873-875, 886-887, 2020, 2055-2056, 2087-2088, 2100-2101, 2112-2113, 2120-2121, 2171-2173, 2176, 2206-2207, 2224-2225, 2227-2228, 2251-2252, 2289-2290, 2303-2304, 2322-2323, 2325-2326, 2416, 2430-2431, 2433-2434, 2457-2462, 2464-2465, 2479-2502, 2520-2534, 2547-2557, 2588-2589, 2602-2603, 2606-2607, 2619, 2646-2647, 2664-2665, 2667, 2812, 2814, 2866-2867, 2875-2876, 2878, 2887-2891, 2926-2927, 2935, 3049, 3186-3187, 3206-3207, 3233, 3468-3469, 3492-3493 |
| python/hopsworks/cli/commands/deployment.py                                      |      305 |      107 |     65% |37-38, 69-70, 74-90, 119-160, 164-167, 171-179, 192-197, 217, 242, 377-378, 380, 386-401, 404, 424-425, 458, 492-493, 518-519, 559, 565-566, 571-572, 575-576, 685-686, 688-689, 695-711, 721-722, 724-725, 745, 748-749, 791-792, 794 |
| python/hopsworks/cli/commands/env.py                                             |       96 |       24 |     75% |32, 48-52, 103-104, 124, 164-184, 241-242, 276-277, 279 |
| python/hopsworks/cli/commands/factory.py                                         |      498 |       84 |     83% |93-99, 128-135, 160-167, 214, 221, 266, 279, 297, 300, 304-308, 316, 332, 412, 419, 425, 442, 461-462, 472-473, 475, 496-497, 517, 544, 559, 571, 595-596, 599, 601, 605, 607, 616, 618-619, 658-690, 702, 706-708, 739-740, 802, 839-840, 842, 965-966 |
| python/hopsworks/cli/commands/fg.py                                              |      560 |      150 |     73% |146-147, 149-150, 228-229, 344-346, 506-538, 647, 652, 657-658, 669, 671, 755-764, 770-771, 775, 777, 820-863, 898, 901-902, 953, 955, 967, 984-985, 1011-1012, 1016-1042, 1086-1087, 1090-1093, 1125-1126, 1129-1132, 1171-1172, 1198-1199, 1218-1219, 1244-1245, 1268-1269, 1278-1284, 1299-1300, 1316, 1322, 1342, 1366-1386, 1408, 1417-1425, 1429-1432 |
| python/hopsworks/cli/commands/files.py                                           |      103 |       31 |     70% |43-44, 77-78, 115-116, 141-148, 181-190, 214-221, 237, 241-242 |
| python/hopsworks/cli/commands/fv.py                                              |      326 |      128 |     61% |61-62, 64, 98-108, 178-194, 290-291, 293, 299-300, 303-304, 308, 330-331, 392-421, 453-454, 459, 497-519, 549, 555-556, 572-577, 598-603, 623-627, 642-654, 673-678, 700-704, 713-717, 727, 738, 747-767, 771-779 |
| python/hopsworks/cli/commands/git.py                                             |       81 |       10 |     88% |141-142, 144-147, 203-212, 225-228, 251-252 |
| python/hopsworks/cli/commands/init.py                                            |        8 |        0 |    100% |           |
| python/hopsworks/cli/commands/job.py                                             |      404 |      157 |     61% |34, 37-44, 54, 56-59, 81-82, 111-112, 116-129, 133-146, 205-206, 213, 216-217, 290-342, 416, 434-435, 444, 494, 503-504, 514, 527-535, 600, 603-606, 613-614, 618-619, 628-629, 632-633, 797-798, 801, 814-828, 844-845, 861-868, 881-886, 903-908, 923-928, 943-949, 955, 959, 967-968, 970, 977-978, 995-998 |
| python/hopsworks/cli/commands/login.py                                           |       27 |       17 |     37% |     53-84 |
| python/hopsworks/cli/commands/logout.py                                          |       18 |        1 |     94% |        33 |
| python/hopsworks/cli/commands/mlsystem.py                                        |      353 |       67 |     81% |57-58, 66, 122, 145-146, 151, 195-196, 219, 248-249, 280-284, 286, 366, 371, 387-389, 412, 414, 416, 430, 498-523, 545, 595-596, 613-623, 662-663, 682, 702, 754, 770 |
| python/hopsworks/cli/commands/model.py                                           |      160 |       51 |     68% |64-65, 68, 87-103, 108, 204, 209-214, 218-226, 239-240, 273-274, 292-299, 340, 342-345, 350, 355, 359-360 |
| python/hopsworks/cli/commands/ontology.py                                        |      404 |       39 |     90% |72, 200, 295-298, 334-337, 427-429, 490-493, 496, 539, 546-547, 583-586, 588, 609, 626, 630-631, 656, 704-705, 799-800, 835-836, 877-878, 894-895 |
| python/hopsworks/cli/commands/project.py                                         |       64 |        6 |     91% |63-64, 107-118 |
| python/hopsworks/cli/commands/search.py                                          |       50 |        4 |     92% |121, 139-140, 203 |
| python/hopsworks/cli/commands/semantic.py                                        |      795 |       43 |     95% |127-128, 215-216, 240, 243-244, 271-278, 339-340, 349, 575, 681-682, 700-701, 797, 853-854, 962-963, 995-999, 1038-1039, 1176-1177, 1441, 1443-1444, 1446, 1547, 1597-1598, 1702, 2229-2230, 2265, 2312 |
| python/hopsworks/cli/commands/session.py                                         |      753 |      294 |     61% |51-53, 169, 247-248, 293-294, 331-332, 363-367, 374, 426, 456-460, 503, 599, 615-621, 804-805, 833, 845, 880-893, 910, 951-996, 1052, 1063-1070, 1074, 1080, 1116, 1127-1128, 1146-1153, 1162-1190, 1197, 1201, 1220, 1258, 1262, 1273-1286, 1289-1295, 1308-1330, 1354-1397, 1411-1437, 1467-1473, 1502-1503, 1526-1534, 1567-1570, 1580-1589, 1599-1609, 1619-1636, 1654-1720, 1736-1781, 1806-1830 |
| python/hopsworks/cli/commands/setup.py                                           |      248 |       50 |     80% |77-84, 105, 113-114, 137, 175-193, 228, 368-371, 385, 389-390, 403, 449, 479-482, 511-512, 598-600, 605, 607, 609, 629, 632 |
| python/hopsworks/cli/commands/skills.py                                          |      122 |       21 |     83% |61-62, 66, 86-108, 188, 195, 294-295, 299 |
| python/hopsworks/cli/commands/superset.py                                        |      280 |       49 |     82% |55-56, 95-105, 120-126, 145-146, 159, 203-204, 342-343, 345, 369-370, 375-376, 392, 395-396, 430, 453-454, 470-476, 512-514, 520-521, 529, 651-652, 697-698 |
| python/hopsworks/cli/commands/td.py                                              |      198 |       81 |     59% |53-54, 58, 62-63, 137-138, 146, 189-217, 244-258, 337-349, 374-379, 411-416, 427-430, 432, 444, 447-449, 460, 464-465, 472-480 |
| python/hopsworks/cli/commands/transformation.py                                  |       84 |       13 |     85% |36-37, 98, 103-104, 115-116, 173, 180-181, 184, 191, 194 |
| python/hopsworks/cli/commands/trino.py                                           |      134 |       79 |     41% |66-67, 72-73, 78-87, 92-97, 110-112, 116-118, 129-156, 222-233, 253, 266, 281-287, 302-307, 321-332 |
| python/hopsworks/cli/commands/update.py                                          |       49 |       15 |     69% |54, 69-70, 73, 76, 87-96, 107-108 |
| python/hopsworks/cli/config.py                                                   |      155 |       22 |     86% |74, 88, 104, 108-109, 118-120, 139, 143, 148-150, 167-168, 244, 246, 330-336 |
| python/hopsworks/cli/factory\_spec.py                                            |      438 |       61 |     86% |106, 145, 154, 156, 221-222, 229-230, 233, 237, 239, 260-261, 278-279, 286, 288, 292, 315, 318, 320, 322, 331, 336, 338, 354-355, 361, 367, 372, 377-378, 381, 387, 389, 397, 405-406, 421-422, 429, 433, 436-437, 449-450, 455-456, 459, 463, 465, 666, 674, 682, 687, 695, 700, 703, 824, 888-890 |
| python/hopsworks/cli/git\_sync.py                                                |      375 |      140 |     63% |73-74, 139-163, 172-197, 224-225, 231-232, 258-259, 264-287, 336, 358-360, 367-382, 387-397, 402-412, 421-480, 505, 522-524, 538-545, 548-550, 575-576, 581-583, 612, 663-664, 666, 684, 697, 701-702, 709-715, 722, 740 |
| python/hopsworks/cli/health.py                                                   |      147 |       23 |     84% |34, 38-39, 41, 46, 50, 56, 60-62, 102-103, 115-120, 191-192, 203-204, 292, 311-312 |
| python/hopsworks/cli/joinspec.py                                                 |       18 |        0 |    100% |           |
| python/hopsworks/cli/lineage.py                                                  |       33 |        4 |     88% | 55, 62-64 |
| python/hopsworks/cli/main.py                                                     |      116 |        8 |     93% |94, 110, 129-130, 350-352, 364 |
| python/hopsworks/cli/output.py                                                   |       86 |        4 |     95% |73, 124-133, 250 |
| python/hopsworks/cli/pipeline\_data.py                                           |      204 |       15 |     93% |57, 65, 108, 117, 145, 282-283, 296-298, 308, 312, 325, 329, 346 |
| python/hopsworks/cli/redact.py                                                   |       39 |        1 |     97% |        61 |
| python/hopsworks/cli/scaffold.py                                                 |      121 |        4 |     97% |177, 205, 208, 317 |
| python/hopsworks/cli/session.py                                                  |       61 |        8 |     87% |75, 96-97, 124, 126-128, 146 |
| python/hopsworks/cli/silver\_status.py                                           |      115 |       12 |     90% |65, 70, 90-91, 100, 114, 116-117, 135, 152, 179-180 |
| python/hopsworks/cli/system\_doc.py                                              |      237 |       15 |     94% |107, 115, 173, 291-292, 336-337, 394, 397-398, 404, 411, 437-439 |
| python/hopsworks/cli/teardown.py                                                 |      578 |       79 |     86% |214-216, 638-641, 648-651, 662-665, 671-674, 694, 699-706, 734-737, 800-803, 825, 838, 854, 868, 895-911, 916, 927, 976, 1012-1054, 1117, 1121-1123, 1147, 1150, 1157, 1159, 1164, 1178 |
| python/hopsworks/cli/templates/\_\_init\_\_.py                                   |        0 |        0 |    100% |           |
| python/hopsworks/cli/terminal\_api.py                                            |       18 |        3 |     83% |     93-97 |
| python/hopsworks/cli/versions.py                                                 |       23 |        0 |    100% |           |
| python/hopsworks/client/\_\_init\_\_.py                                          |       15 |        0 |    100% |           |
| python/hopsworks/client/auth/\_\_init\_\_.py                                     |        4 |        4 |      0% |       5-8 |
| python/hopsworks/client/base/\_\_init\_\_.py                                     |        2 |        2 |      0% |       5-6 |
| python/hopsworks/client/exceptions/\_\_init\_\_.py                               |       24 |        0 |    100% |           |
| python/hopsworks/client/external/\_\_init\_\_.py                                 |        2 |        2 |      0% |       5-6 |
| python/hopsworks/client/hopsworks/\_\_init\_\_.py                                |        2 |        2 |      0% |       5-6 |
| python/hopsworks/command/\_\_init\_\_.py                                         |        2 |        2 |      0% |       5-6 |
| python/hopsworks/connection/\_\_init\_\_.py                                      |        2 |        2 |      0% |       5-6 |
| python/hopsworks/constants.py                                                    |        2 |        2 |      0% |     17-44 |
| python/hopsworks/core/\_\_init\_\_.py                                            |       12 |       12 |      0% |      5-16 |
| python/hopsworks/core/alerts\_api/\_\_init\_\_.py                                |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/app\_api/\_\_init\_\_.py                                   |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/costs\_api/\_\_init\_\_.py                                 |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/dataset\_api/\_\_init\_\_.py                               |        3 |        3 |      0% |       5-7 |
| python/hopsworks/core/env\_var\_api/\_\_init\_\_.py                              |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/environment\_api/\_\_init\_\_.py                           |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/execution\_api/\_\_init\_\_.py                             |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/git\_api/\_\_init\_\_.py                                   |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/git\_op\_execution\_api/\_\_init\_\_.py                    |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/git\_provider\_api/\_\_init\_\_.py                         |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/git\_remote\_api/\_\_init\_\_.py                           |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/hosts\_api/\_\_init\_\_.py                                 |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/ingestion\_job/\_\_init\_\_.py                             |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/ingestion\_job\_conf/\_\_init\_\_.py                       |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/inode/\_\_init\_\_.py                                      |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/job\_api/\_\_init\_\_.py                                   |        3 |        3 |      0% |       5-7 |
| python/hopsworks/core/job\_configuration/\_\_init\_\_.py                         |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/kafka\_api/\_\_init\_\_.py                                 |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/keywords\_api/\_\_init\_\_.py                              |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/library\_api/\_\_init\_\_.py                               |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/opensearch/\_\_init\_\_.py                                 |        3 |        3 |      0% |       5-7 |
| python/hopsworks/core/opensearch\_api/\_\_init\_\_.py                            |        3 |        3 |      0% |       5-7 |
| python/hopsworks/core/project\_api/\_\_init\_\_.py                               |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/project\_members\_api/\_\_init\_\_.py                      |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/rest\_endpoint/\_\_init\_\_.py                             |       12 |       12 |      0% |      5-16 |
| python/hopsworks/core/search\_api/\_\_init\_\_.py                                |       14 |       14 |      0% |      5-18 |
| python/hopsworks/core/secret\_api/\_\_init\_\_.py                                |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/semantic\_layer\_api/\_\_init\_\_.py                       |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/services\_api/\_\_init\_\_.py                              |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/superset\_api/\_\_init\_\_.py                              |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/tag\_schemas\_api/\_\_init\_\_.py                          |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/tags\_api/\_\_init\_\_.py                                  |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/trino\_api/\_\_init\_\_.py                                 |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/trino\_catalog\_api/\_\_init\_\_.py                        |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/users\_api/\_\_init\_\_.py                                 |        2 |        2 |      0% |       5-6 |
| python/hopsworks/core/variable\_api/\_\_init\_\_.py                              |        2 |        2 |      0% |       5-6 |
| python/hopsworks/cost/\_\_init\_\_.py                                            |        5 |        5 |      0% |       5-9 |
| python/hopsworks/decorators/\_\_init\_\_.py                                      |        8 |        8 |      0% |      5-12 |
| python/hopsworks/engine/\_\_init\_\_.py                                          |        0 |        0 |    100% |           |
| python/hopsworks/engine/environment\_engine/\_\_init\_\_.py                      |        2 |        2 |      0% |       5-6 |
| python/hopsworks/engine/execution\_engine/\_\_init\_\_.py                        |        2 |        2 |      0% |       5-6 |
| python/hopsworks/engine/git\_engine/\_\_init\_\_.py                              |        2 |        2 |      0% |       5-6 |
| python/hopsworks/env\_var/\_\_init\_\_.py                                        |        2 |        2 |      0% |       5-6 |
| python/hopsworks/environment/\_\_init\_\_.py                                     |        2 |        2 |      0% |       5-6 |
| python/hopsworks/execution/\_\_init\_\_.py                                       |        2 |        2 |      0% |       5-6 |
| python/hopsworks/git\_commit/\_\_init\_\_.py                                     |        2 |        2 |      0% |       5-6 |
| python/hopsworks/git\_file\_status/\_\_init\_\_.py                               |        2 |        2 |      0% |       5-6 |
| python/hopsworks/git\_op\_execution/\_\_init\_\_.py                              |        2 |        2 |      0% |       5-6 |
| python/hopsworks/git\_provider/\_\_init\_\_.py                                   |        2 |        2 |      0% |       5-6 |
| python/hopsworks/git\_remote/\_\_init\_\_.py                                     |        2 |        2 |      0% |       5-6 |
| python/hopsworks/git\_repo/\_\_init\_\_.py                                       |        2 |        2 |      0% |       5-6 |
| python/hopsworks/gpu\_availability/\_\_init\_\_.py                               |        2 |        2 |      0% |       5-6 |
| python/hopsworks/job/\_\_init\_\_.py                                             |        2 |        2 |      0% |       5-6 |
| python/hopsworks/job\_schedule/\_\_init\_\_.py                                   |        2 |        2 |      0% |       5-6 |
| python/hopsworks/kafka\_schema/\_\_init\_\_.py                                   |        2 |        2 |      0% |       5-6 |
| python/hopsworks/kafka\_topic/\_\_init\_\_.py                                    |        2 |        2 |      0% |       5-6 |
| python/hopsworks/library/\_\_init\_\_.py                                         |        2 |        2 |      0% |       5-6 |
| python/hopsworks/mcp/\_\_init\_\_.py                                             |        3 |        0 |    100% |           |
| python/hopsworks/mcp/models/\_\_init\_\_.py                                      |        0 |        0 |    100% |           |
| python/hopsworks/mcp/models/dataset.py                                           |       25 |        0 |    100% |           |
| python/hopsworks/mcp/models/feature\_group.py                                    |       20 |        0 |    100% |           |
| python/hopsworks/mcp/models/job.py                                               |       34 |        1 |     97% |        75 |
| python/hopsworks/mcp/models/ontology.py                                          |       24 |        0 |    100% |           |
| python/hopsworks/mcp/models/project.py                                           |        3 |        0 |    100% |           |
| python/hopsworks/mcp/models/semantic\_layer.py                                   |       31 |        0 |    100% |           |
| python/hopsworks/mcp/prompts/\_\_init\_\_.py                                     |        2 |        0 |    100% |           |
| python/hopsworks/mcp/prompts/project.py                                          |       26 |       11 |     58% |48-51, 62-65, 76-79, 87, 95 |
| python/hopsworks/mcp/prompts/system.py                                           |       12 |        2 |     83% |    43, 51 |
| python/hopsworks/mcp/resources/\_\_init\_\_.py                                   |        0 |        0 |    100% |           |
| python/hopsworks/mcp/resources/project.py                                        |       28 |       14 |     50% |59-64, 86-90, 108-113 |
| python/hopsworks/mcp/run\_server.py                                              |       69 |       29 |     58% |41-45, 53-55, 174, 179, 193-234 |
| python/hopsworks/mcp/server.py                                                   |       33 |        2 |     94% |   71, 112 |
| python/hopsworks/mcp/tools/\_\_init\_\_.py                                       |        8 |        0 |    100% |           |
| python/hopsworks/mcp/tools/auth.py                                               |       17 |        5 |     71% |     79-96 |
| python/hopsworks/mcp/tools/dataset.py                                            |       72 |       49 |     32% |75-89, 122-137, 170-184, 222-239, 267-273, 288-297 |
| python/hopsworks/mcp/tools/feature\_group.py                                     |       66 |       45 |     32% |57-64, 69-78, 84-92, 105-108, 117-122, 147-176, 187-192 |
| python/hopsworks/mcp/tools/jobs.py                                               |       25 |       11 |     56% |59-66, 81-89 |
| python/hopsworks/mcp/tools/ontology.py                                           |       66 |       16 |     76% |44, 50-51, 119, 141, 196, 218-221, 260-261, 266-269 |
| python/hopsworks/mcp/tools/project.py                                            |       59 |       30 |     49% |64, 77, 83, 115-135, 152-158, 180-184, 204-209 |
| python/hopsworks/mcp/tools/semantic\_layer.py                                    |      155 |       17 |     89% |77-80, 204, 271, 314, 354, 389, 419, 454, 490, 527, 549, 568, 591, 618 |
| python/hopsworks/mcp/tools/terminal.py                                           |       59 |       36 |     39% |36-38, 62-65, 81-111, 123-127, 141-147, 162-168 |
| python/hopsworks/mcp/utils/\_\_init\_\_.py                                       |        0 |        0 |    100% |           |
| python/hopsworks/mcp/utils/auth.py                                               |       11 |        0 |    100% |           |
| python/hopsworks/mcp/utils/sdk.py                                                |       23 |        0 |    100% |           |
| python/hopsworks/mcp/utils/tags.py                                               |       17 |        0 |    100% |           |
| python/hopsworks/project/\_\_init\_\_.py                                         |        2 |        0 |    100% |           |
| python/hopsworks/project\_member/\_\_init\_\_.py                                 |        2 |        2 |      0% |       5-6 |
| python/hopsworks/secret/\_\_init\_\_.py                                          |        2 |        2 |      0% |       5-6 |
| python/hopsworks/semantic\_layer/\_\_init\_\_.py                                 |       11 |       11 |      0% |      5-15 |
| python/hopsworks/spark.py                                                        |       17 |       17 |      0% |     18-98 |
| python/hopsworks/tag/\_\_init\_\_.py                                             |        2 |        2 |      0% |       5-6 |
| python/hopsworks/triggered\_alert/\_\_init\_\_.py                                |        2 |        2 |      0% |       5-6 |
| python/hopsworks/user/\_\_init\_\_.py                                            |        3 |        3 |      0% |       5-7 |
| python/hopsworks/util/\_\_init\_\_.py                                            |       32 |       32 |      0% |      5-36 |
| python/hopsworks/version.py                                                      |        2 |        2 |      0% |     17-22 |
| python/hopsworks\_common/\_\_init\_\_.py                                         |        0 |        0 |    100% |           |
| python/hopsworks\_common/alert.py                                                |      160 |       48 |     70% |97-109, 123, 135, 141, 147, 153, 156, 164, 173, 176, 196-207, 213, 219, 225, 229, 241, 260-270, 276, 282, 286, 297, 317-328, 334, 340, 346, 350, 362, 383-395, 401, 407, 413, 419, 423, 436 |
| python/hopsworks\_common/alert\_receiver.py                                      |      212 |       94 |     56% |32-37, 40, 48, 69, 74, 77, 81, 87, 90, 100-105, 108, 116, 137, 142, 145, 149, 155, 158, 169-177, 180, 184, 199-201, 205-208, 213, 218, 221, 225, 232, 235, 245-250, 253, 257, 278, 283, 286, 290, 296, 299, 346-347, 359, 365, 371, 377, 380, 384-399, 402, 405-413, 416 |
| python/hopsworks\_common/alert\_route.py                                         |       50 |       12 |     76% |50-51, 56, 61, 66, 71, 76, 86, 89, 93, 104, 107 |
| python/hopsworks\_common/app.py                                                  |      403 |       20 |     95% |159, 168, 211, 269, 285, 297, 303, 309, 390, 407, 456, 468, 684-687, 731-732, 807, 813 |
| python/hopsworks\_common/client/\_\_init\_\_.py                                  |       95 |       14 |     85% |46-62, 83, 96, 129, 137, 147, 187, 205 |
| python/hopsworks\_common/client/auth.py                                          |       36 |        9 |     75% |39-40, 77-83 |
| python/hopsworks\_common/client/base.py                                          |      297 |       47 |     84% |78-83, 91-96, 100, 104, 108-109, 120, 123-124, 170, 222, 249, 274, 292-293, 337, 466, 471, 477, 498, 543, 553-555, 563-567, 571-576, 580-587 |
| python/hopsworks\_common/client/exceptions.py                                    |      176 |        9 |     95% |52-54, 60, 160-164, 172, 184, 379 |
| python/hopsworks\_common/client/external.py                                      |      206 |       74 |     64% |63-106, 121, 127-139, 144-189, 192-196, 271-294, 392-393, 401-405, 432, 435, 439, 443 |
| python/hopsworks\_common/client/hopsworks.py                                     |      102 |       63 |     38% |56-82, 86-92, 96, 99, 102, 105, 113-118, 126-131, 134-142, 145-149, 157-164, 175, 178, 182 |
| python/hopsworks\_common/client/istio/\_\_init\_\_.py                            |       14 |        5 |     64% |     29-34 |
| python/hopsworks\_common/client/istio/base.py                                    |       35 |       11 |     69% |53-55, 65-70, 74, 80 |
| python/hopsworks\_common/client/istio/external.py                                |       30 |        4 |     87% |69, 80, 83, 87 |
| python/hopsworks\_common/client/istio/grpc/\_\_init\_\_.py                       |        0 |        0 |    100% |           |
| python/hopsworks\_common/client/istio/grpc/errors.py                             |        7 |        2 |     71% |    30, 33 |
| python/hopsworks\_common/client/istio/grpc/exceptions.py                         |       58 |       58 |      0% |    19-131 |
| python/hopsworks\_common/client/istio/grpc/inference\_client.py                  |       81 |       22 |     73% |29, 32-41, 53-58, 148, 156, 159, 170-186 |
| python/hopsworks\_common/client/istio/grpc/proto/\_\_init\_\_.py                 |        0 |        0 |    100% |           |
| python/hopsworks\_common/client/istio/grpc/proto/grpc\_predict\_v2\_pb2.py       |      148 |       67 |     55% |   382-450 |
| python/hopsworks\_common/client/istio/grpc/proto/grpc\_predict\_v2\_pb2\_grpc.py |       76 |       43 |     43% |39-74, 91-93, 102-104, 113-115, 127-129, 141-143, 155-157, 166-168, 177-179, 183-228, 248, 277, 306, 335, 364, 393, 422, 451 |
| python/hopsworks\_common/client/istio/hopsworks.py                               |       60 |       29 |     52% |52-64, 67-76, 79-83, 86, 90-92, 103, 106 |
| python/hopsworks\_common/client/istio/utils/\_\_init\_\_.py                      |        0 |        0 |    100% |           |
| python/hopsworks\_common/client/istio/utils/infer\_type.py                       |      330 |      233 |     29% |55, 75-105, 121-123, 126-129, 140, 151, 159, 222, 231, 234-241, 259-316, 320-336, 374-375, 379-389, 404-417, 425-452, 465-474, 500-507, 518, 529, 534, 545, 556, 564, 572-579, 595-652, 683-692, 696-706, 717-727, 740-755, 763-790 |
| python/hopsworks\_common/client/istio/utils/numpy\_codec.py                      |       35 |       29 |     17% |24-39, 44-70 |
| python/hopsworks\_common/client/online\_store\_rest\_client.py                   |      388 |      102 |     74% |79, 98-104, 115-119, 121, 157, 161, 186-193, 208, 210, 216, 219, 225, 233, 252, 287, 296, 312, 317-320, 342, 350, 355, 360, 366, 408-448, 477, 518-520, 574, 616-626, 658-664, 678, 704, 711, 718, 727, 733, 743, 748-749, 760-773, 799, 804, 812 |
| python/hopsworks\_common/command.py                                              |       25 |        4 |     84% |     49-52 |
| python/hopsworks\_common/connection.py                                           |      292 |       96 |     67% |170-174, 182-186, 194-198, 221-223, 268, 303, 318-329, 339, 352, 366, 372-377, 401-469, 552, 556, 560-562, 651, 665, 670, 674, 679, 683, 688, 692, 697, 701, 706, 715, 719, 723, 728, 737-740, 745, 750, 753-754, 757 |
| python/hopsworks\_common/constants.py                                            |      210 |        2 |     99% |    36, 39 |
| python/hopsworks\_common/core/\_\_init\_\_.py                                    |        0 |        0 |    100% |           |
| python/hopsworks\_common/core/alerts\_api.py                                     |      270 |      170 |     37% |178-181, 213-216, 245-248, 281-291, 325-336, 375-387, 423-436, 477-491, 540-574, 624-662, 712-737, 778-802, 830-834, 868-873, 916-981, 1005-1009, 1052-1084, 1117-1121, 1133-1136, 1144-1189, 1201-1205, 1208-1221 |
| python/hopsworks\_common/core/app\_api.py                                        |      204 |       39 |     81% |79-85, 102-116, 280, 293, 302, 304, 386-401, 405-416, 484-485, 524-531, 537 |
| python/hopsworks\_common/core/constants.py                                       |       39 |        2 |     95% |     72-73 |
| python/hopsworks\_common/core/costs\_api.py                                      |       35 |        0 |    100% |           |
| python/hopsworks\_common/core/dataset.py                                         |       31 |       14 |     55% |33-37, 41-44, 48, 52, 56, 60, 64 |
| python/hopsworks\_common/core/dataset\_api.py                                    |      393 |      190 |     52% |109-171, 225, 234, 241, 246, 249-283, 307-373, 395, 420-423, 426, 495-499, 529, 544-545, 559, 572-574, 588, 633, 638, 648-656, 705, 772-790, 816-834, 852-875, 913-914, 1012-1016, 1045-1097, 1116, 1140, 1164-1176, 1190-1200, 1226-1227 |
| python/hopsworks\_common/core/env\_var\_api.py                                   |       59 |        1 |     98% |       254 |
| python/hopsworks\_common/core/environment\_api.py                                |       73 |       14 |     81% |165-170, 203-208, 274-284 |
| python/hopsworks\_common/core/execution\_api.py                                  |       75 |       19 |     75% |68, 95-106, 111-117, 125-134, 137-147, 150-160 |
| python/hopsworks\_common/core/execution\_pod\_log.py                             |       41 |        2 |     95% |   81, 102 |
| python/hopsworks\_common/core/factory\_api.py                                    |       21 |       10 |     52% |29-30, 35, 40-41, 46-47, 58, 64, 74 |
| python/hopsworks\_common/core/feature\_logging\_arrow.py                         |      197 |       27 |     86% |60, 81, 122, 130, 149, 169, 172, 183, 198, 202, 207, 209-210, 267, 269, 273, 276, 279, 333, 341-344, 349, 372, 374-381 |
| python/hopsworks\_common/core/feature\_logging\_async.py                         |       97 |       13 |     87% |66-69, 78, 97-98, 115, 120, 147-152 |
| python/hopsworks\_common/core/feature\_logging\_buffer.py                        |       50 |        2 |     96% |     30-31 |
| python/hopsworks\_common/core/feature\_logging\_file.py                          |      683 |       93 |     86% |46-47, 116-119, 142, 153-154, 160, 178-179, 210-216, 257, 266, 302-304, 312-314, 338-356, 429-430, 451-452, 560, 602-603, 612, 664-665, 689, 695-696, 701-703, 735-736, 744, 815-820, 826-827, 845, 855, 884, 899-913, 918-923, 935, 938-944, 967-969, 980, 984-985, 1003-1004, 1010, 1113-1114, 1156 |
| python/hopsworks\_common/core/git\_api.py                                        |      198 |      111 |     44% |89, 108, 118, 127, 178-185, 200, 219, 251-254, 271, 300-304, 307-315, 318-341, 344-366, 371-394, 397-430, 433-460, 463-490, 493-520, 523-549, 552-579, 582-606, 609-622, 628-634 |
| python/hopsworks\_common/core/git\_op\_execution\_api.py                         |        9 |        4 |     56% |     24-36 |
| python/hopsworks\_common/core/git\_provider\_api.py                              |       45 |       31 |     31% |31-34, 39-44, 49-67, 70-81, 88-96 |
| python/hopsworks\_common/core/git\_remote\_api.py                                |       35 |       25 |     29% |25, 28-43, 46-61, 64-88, 91-113 |
| python/hopsworks\_common/core/gpu\_api.py                                        |        8 |        0 |    100% |           |
| python/hopsworks\_common/core/hosts\_api.py                                      |       10 |        3 |     70% |     28-32 |
| python/hopsworks\_common/core/ingestion\_job.py                                  |       19 |        0 |    100% |           |
| python/hopsworks\_common/core/ingestion\_job\_conf.py                            |       39 |       14 |     64% |33-36, 40, 44, 48, 52, 56, 60, 64, 68, 71, 74 |
| python/hopsworks\_common/core/inode.py                                           |       41 |        6 |     85% |51, 55, 59, 67, 71, 75 |
| python/hopsworks\_common/core/job\_api.py                                        |      140 |       60 |     57% |81-94, 111-119, 159-160, 179-189, 197-204, 237-244, 252-257, 264-267, 283-287, 353-356, 372-383, 394-403, 415-424, 442-457, 472-482 |
| python/hopsworks\_common/core/job\_configuration.py                              |       28 |        1 |     96% |        93 |
| python/hopsworks\_common/core/kafka\_api.py                                      |       99 |       56 |     43% |70-82, 128-149, 165-170, 183-186, 196-204, 213-223, 236-243, 259-275, 292-296, 305-316, 321-330, 340, 369-389 |
| python/hopsworks\_common/core/keywords\_api.py                                   |       48 |        0 |    100% |           |
| python/hopsworks\_common/core/library\_api.py                                    |       35 |        4 |     89% |     41-54 |
| python/hopsworks\_common/core/ml\_system\_api.py                                 |       36 |        1 |     97% |        96 |
| python/hopsworks\_common/core/native.py                                          |       36 |        0 |    100% |           |
| python/hopsworks\_common/core/ontology\_api.py                                   |      351 |       22 |     94% |192, 207, 228, 248-249, 251, 620, 758-759, 764, 791-793, 805, 824-827, 843-844, 861-864, 866-867 |
| python/hopsworks\_common/core/opensearch.py                                      |      340 |       13 |     96% |69, 119, 197, 469, 570, 586-590, 678-679, 688, 742-743, 747 |
| python/hopsworks\_common/core/opensearch\_api.py                                 |       80 |       13 |     84% |126-137, 150-151, 209-214 |
| python/hopsworks\_common/core/project\_api.py                                    |       67 |       31 |     54% |39-43, 54-64, 76-79, 90-94, 108-115, 192-198, 201-204 |
| python/hopsworks\_common/core/project\_members\_api.py                           |       79 |        1 |     99% |       104 |
| python/hopsworks\_common/core/rest.py                                            |       18 |        1 |     94% |        63 |
| python/hopsworks\_common/core/rest\_endpoint.py                                  |      236 |       59 |     75% |48-51, 60, 63, 68, 102, 106-109, 115, 124, 130, 141, 144-146, 152, 157, 167, 182-183, 186, 201-203, 206, 271-277, 280, 305-310, 313, 325, 333, 366, 382, 385, 410-413, 418, 429-433, 440, 450 |
| python/hopsworks\_common/core/search\_api.py                                     |      133 |       62 |     53% |59-61, 67, 73, 79, 83, 86, 98-117, 124, 129, 133, 136, 148-152, 251, 313-322, 376-385, 439-448, 499-508, 528-539, 561-576, 602, 608, 624-626, 630-632 |
| python/hopsworks\_common/core/secret\_api.py                                     |       61 |       16 |     74% |57-62, 92-93, 119-125, 161-163, 231-237 |
| python/hopsworks\_common/core/semantic\_layer\_api.py                            |      573 |       14 |     98% |116-117, 471, 675, 983-984, 986, 1178, 1337, 1421-1425 |
| python/hopsworks\_common/core/services\_api.py                                   |       10 |        3 |     70% |     30-35 |
| python/hopsworks\_common/core/sink\_job\_configuration.py                        |      426 |       60 |     86% |67, 95-96, 99, 106-107, 115, 119, 124, 128, 152, 186-193, 195, 203, 249, 332, 341, 439, 443, 448, 452, 463, 467, 480, 486-498, 507-515, 520, 594, 605, 614, 623, 632, 641, 650, 674, 683, 692, 702, 714, 726, 864 |
| python/hopsworks\_common/core/superset\_api.py                                   |      174 |       46 |     74% |111-112, 212, 242-254, 267, 277, 292, 305, 339-352, 365, 375, 390, 403, 435-449, 462, 472, 487, 502, 512 |
| python/hopsworks\_common/core/superset\_mcp\_api.py                              |       85 |        6 |     93% |122, 148, 163, 179, 183-184 |
| python/hopsworks\_common/core/tag\_schemas\_api.py                               |       62 |       20 |     68% |66-67, 83-86, 150, 161-164, 200-203, 226, 232-235 |
| python/hopsworks\_common/core/tags\_api.py                                       |       46 |        5 |     89% |67, 85-90, 175 |
| python/hopsworks\_common/core/trino\_api.py                                      |       95 |        1 |     99% |       225 |
| python/hopsworks\_common/core/trino\_catalog\_api.py                             |       63 |        2 |     97% |   130-131 |
| python/hopsworks\_common/core/type\_systems.py                                   |      277 |       45 |     84% |220, 222, 338, 391, 413-415, 421-443, 483, 504, 508-532, 539 |
| python/hopsworks\_common/core/users\_api.py                                      |      111 |        2 |     98% |  260, 262 |
| python/hopsworks\_common/core/variable\_api.py                                   |       57 |       26 |     54% |75-83, 97-102, 113, 176-184, 194-195, 203-207 |
| python/hopsworks\_common/cost.py                                                 |      116 |        8 |     93% |94, 101, 137, 141, 144, 177, 180, 273 |
| python/hopsworks\_common/decorators.py                                           |      109 |        6 |     94% |138, 164, 184, 194, 204, 214 |
| python/hopsworks\_common/engine/\_\_init\_\_.py                                  |        0 |        0 |    100% |           |
| python/hopsworks\_common/engine/alerts\_engine.py                                |       64 |        2 |     97% |   45, 101 |
| python/hopsworks\_common/engine/environment\_engine.py                           |       68 |        5 |     93% |   191-204 |
| python/hopsworks\_common/engine/execution\_engine.py                             |      124 |       41 |     67% |62, 64, 127-136, 154-179, 203, 214-228, 238-244, 251, 271 |
| python/hopsworks\_common/engine/git\_engine.py                                   |       40 |        1 |     98% |        65 |
| python/hopsworks\_common/env\_var.py                                             |       75 |        6 |     92% |106, 112, 120, 147, 150, 158 |
| python/hopsworks\_common/environment.py                                          |      216 |        9 |     96% |68, 75, 87, 398-399, 599, 642, 745, 748 |
| python/hopsworks\_common/execution.py                                            |      190 |       18 |     91% |170, 176, 182, 188, 194, 200, 260, 265, 300, 346, 359, 399, 464, 467, 470, 475-483 |
| python/hopsworks\_common/git\_commit.py                                          |       53 |       26 |     51% |40-49, 53-60, 66, 72, 78, 84, 90, 93, 96, 99 |
| python/hopsworks\_common/git\_file\_status.py                                    |       37 |       15 |     59% |34-36, 40-45, 51, 69, 75, 78, 81, 84 |
| python/hopsworks\_common/git\_op\_execution.py                                   |       54 |       25 |     54% |44-52, 56-57, 62, 67, 72, 77, 82, 87, 92, 97, 102, 107-114 |
| python/hopsworks\_common/git\_provider.py                                        |       40 |       15 |     62% |42-45, 50-53, 59, 65, 71, 81, 84, 87, 90 |
| python/hopsworks\_common/git\_remote.py                                          |       37 |       15 |     59% |40-43, 47-52, 58, 64, 74, 77, 80, 83 |
| python/hopsworks\_common/git\_repo.py                                            |      129 |       50 |     61% |52-68, 72-77, 83, 89, 95, 101, 107, 113, 119, 125, 137, 150, 164-167, 179, 192, 205, 220, 234, 248, 262, 277, 292, 321, 336, 348, 351, 354, 357 |
| python/hopsworks\_common/gpu\_availability.py                                    |       51 |        1 |     98% |       113 |
| python/hopsworks\_common/job.py                                                  |      228 |       41 |     82% |115, 138, 158, 305, 361-365, 385-389, 401, 418, 431, 437-454, 465, 538-554, 560-561, 606, 622, 655, 658-661, 757, 760, 763, 768-770 |
| python/hopsworks\_common/job\_schedule.py                                        |       90 |       10 |     89% |112, 115, 118, 154, 160, 166, 176, 182, 188, 194 |
| python/hopsworks\_common/kafka\_schema.py                                        |       51 |       22 |     57% |36-41, 45-50, 53-55, 61, 67, 73, 79, 92, 95, 98, 101 |
| python/hopsworks\_common/kafka\_topic.py                                         |      106 |       17 |     84% |70, 97-99, 118-120, 130, 136, 146, 152, 162, 168, 183, 186, 198, 201 |
| python/hopsworks\_common/library.py                                              |       19 |        0 |    100% |           |
| python/hopsworks\_common/project.py                                              |      198 |       43 |     78% |118, 130, 142, 148, 259-262, 271-274, 283, 301, 306, 315, 324, 369, 378, 544, 553-555, 578-580, 589-591, 611-613, 625, 637, 667, 710, 715, 718, 721-723, 728-729 |
| python/hopsworks\_common/project\_member.py                                      |       74 |        9 |     88% |59, 80, 86, 92, 116, 184, 187, 194, 197 |
| python/hopsworks\_common/request\_metrics.py                                     |      110 |       14 |     87% |113, 151-164 |
| python/hopsworks\_common/search\_results.py                                      |      421 |       40 |     90% |61, 110, 116, 122, 156-172, 253-262, 600, 606, 612, 618, 648, 660, 666, 684, 690, 696, 702, 822 |
| python/hopsworks\_common/secret.py                                               |       61 |       11 |     82% |61, 80, 86, 92, 98, 110, 113, 116, 119-121 |
| python/hopsworks\_common/semantic\_layer.py                                      |      572 |       16 |     97% |123-125, 170, 187, 218, 328, 411, 532, 535, 550, 568, 613, 654, 705, 1854 |
| python/hopsworks\_common/spark\_connect\_utils.py                                |       38 |        4 |     89% |66-67, 103-104 |
| python/hopsworks\_common/tag.py                                                  |      110 |        7 |     94% |73, 143, 172, 193, 205, 220, 223 |
| python/hopsworks\_common/tracing.py                                              |       96 |        5 |     95% |70-74, 210 |
| python/hopsworks\_common/triggered\_alert.py                                     |       87 |       39 |     55% |26-28, 32-35, 38, 41, 48, 51, 71-79, 83-88, 94, 100, 106, 112, 118, 124, 130, 136, 142, 145, 148, 161, 164 |
| python/hopsworks\_common/usage.py                                                |      179 |      105 |     41% |48-52, 55-57, 60-62, 65-67, 70-72, 75-85, 88-90, 93, 96, 99-101, 104, 126-127, 130-131, 134-141, 144, 170, 175, 179, 184-186, 190-191, 195-199, 203-205, 209-212, 216-224, 232-257, 261-288, 292-296 |
| python/hopsworks\_common/user.py                                                 |       92 |        4 |     96% |76, 79, 145, 148 |
| python/hopsworks\_common/util.py                                                 |      676 |       78 |     88% |76-77, 89-114, 117-120, 182, 340, 345, 465, 507-534, 539, 651, 670, 674-677, 685-691, 696-698, 719, 749, 776, 892, 898-900, 935-940, 985, 996-1007, 1092, 1123, 1429, 1454, 1480, 1485 |
| python/hopsworks\_common/version.py                                              |        1 |        0 |    100% |           |
| python/hsfs/\_\_init\_\_.py                                                      |       24 |        3 |     88% |52, 73, 83 |
| python/hsfs/builtin\_transformations.py                                          |      242 |      179 |     26% |37-41, 49-55, 76-90, 98-101, 129-138, 156-157, 190-220, 241-281, 302-343, 366-394, 416-437, 460-494, 527-557, 579-581, 600-603, 629-633, 654-659, 689-691 |
| python/hsfs/client/\_\_init\_\_.py                                               |        2 |        0 |    100% |           |
| python/hsfs/client/auth/\_\_init\_\_.py                                          |        4 |        4 |      0% |       5-8 |
| python/hsfs/client/base/\_\_init\_\_.py                                          |        2 |        0 |    100% |           |
| python/hsfs/client/exceptions.py                                                 |        2 |        0 |    100% |           |
| python/hsfs/client/external/\_\_init\_\_.py                                      |        2 |        2 |      0% |       5-6 |
| python/hsfs/client/hopsworks/\_\_init\_\_.py                                     |        2 |        2 |      0% |       5-6 |
| python/hsfs/client/online\_store\_rest\_client/\_\_init\_\_.py                   |        4 |        4 |      0% |       5-8 |
| python/hsfs/connection.py                                                        |        2 |        0 |    100% |           |
| python/hsfs/constructor/\_\_init\_\_.py                                          |        0 |        0 |    100% |           |
| python/hsfs/constructor/external\_feature\_group\_alias.py                       |       21 |        1 |     95% |        38 |
| python/hsfs/constructor/filter.py                                                |      111 |       11 |     90% |55, 69, 78, 83, 86, 190, 193, 199, 202, 207, 210 |
| python/hsfs/constructor/fs\_query.py                                             |       77 |       19 |     75% |75, 83, 109, 127, 139, 143, 147, 153-159, 170-171, 182-183, 197-198 |
| python/hsfs/constructor/hudi\_feature\_group\_alias.py                           |       26 |        0 |    100% |           |
| python/hsfs/constructor/inference\_spine.py                                      |      193 |       10 |     95% |75-76, 94-95, 124, 258, 360, 374, 396, 412 |
| python/hsfs/constructor/join.py                                                  |       39 |        1 |     97% |        84 |
| python/hsfs/constructor/lookback.py                                              |      147 |       13 |     91% |82, 172, 174, 176, 181, 321, 323, 348, 350, 357, 360, 363, 366 |
| python/hsfs/constructor/partitioned\_by\_translator.py                           |      140 |       23 |     84% |106, 130, 132, 134, 186, 190-191, 195-196, 215, 217, 221-222, 246, 248, 284-288, 294, 301, 306 |
| python/hsfs/constructor/prediction\_times.py                                     |      210 |       16 |     92% |67, 72, 125, 135, 305, 331, 340, 347, 358, 375, 378-380, 397, 425, 504 |
| python/hsfs/constructor/prepared\_statement\_parameter.py                        |       35 |        8 |     77% |46-48, 51, 54, 57, 69, 73 |
| python/hsfs/constructor/query.py                                                 |      436 |       70 |     84% |129-131, 188, 409, 414, 452-454, 549-551, 605-610, 640, 843-849, 912-915, 959, 977, 1014, 1023-1041, 1059-1063, 1086-1088, 1094, 1097, 1102, 1105-1111, 1148, 1157, 1161, 1199, 1227-1230, 1334-1341, 1376-1377, 1379, 1388-1389, 1400 |
| python/hsfs/constructor/serving\_prepared\_statement.py                          |       65 |       19 |     71% |61-63, 66, 69, 76-82, 86, 90, 96, 100, 104, 108, 112, 136, 140 |
| python/hsfs/core/\_\_init\_\_.py                                                 |        0 |        0 |    100% |           |
| python/hsfs/core/arrow\_flight\_client.py                                        |      374 |      191 |     49% |33, 76-80, 84, 88, 94, 105, 113, 135, 142, 187, 197, 241-242, 257-265, 272-291, 299-305, 310-324, 331, 336, 371-375, 383-390, 400-403, 409-416, 419-422, 425-428, 431-433, 436-438, 446-455, 459, 466-481, 492-510, 516-522, 535-537, 550-566, 584-605, 610-612, 636-638, 660-661, 686-712, 720, 724, 729, 733, 747, 752 |
| python/hsfs/core/chart.py                                                        |      101 |       39 |     61% |47-55, 59-66, 69, 82, 87, 91, 96, 100, 105, 109, 114, 118, 123, 127, 132, 136, 141, 145, 150, 154, 159, 163, 172-174, 185-187 |
| python/hsfs/core/chart\_api.py                                                   |       24 |       15 |     38% |24-31, 39-46, 55-63, 72-80, 88-96 |
| python/hsfs/core/constants.py                                                    |        2 |        0 |    100% |           |
| python/hsfs/core/dashboard.py                                                    |       53 |       21 |     60% |41-43, 47-54, 57, 64, 69, 73, 78, 82, 87, 91, 100-102, 113-115 |
| python/hsfs/core/dashboard\_api.py                                               |       24 |       15 |     38% |24-31, 39-46, 55-63, 72-80, 88-96 |
| python/hsfs/core/data\_source.py                                                 |      242 |       21 |     91% |157, 164, 167, 202, 265, 319, 343, 413, 450, 607, 656, 668, 684, 696, 827, 831, 836, 840, 854, 902, 904 |
| python/hsfs/core/data\_source\_api.py                                            |      131 |       57 |     56% |93-104, 109-120, 127-153, 161-169, 177-191, 207-223, 233-247, 263-291, 322-336, 417-429 |
| python/hsfs/core/data\_source\_credentials\_api.py                               |       32 |        0 |    100% |           |
| python/hsfs/core/data\_source\_data.py                                           |       54 |        3 |     94% |70, 80, 116 |
| python/hsfs/core/dataset\_api/\_\_init\_\_.py                                    |        2 |        0 |    100% |           |
| python/hsfs/core/delta\_engine.py                                                |      888 |      162 |     82% |61, 84-88, 107-126, 168-169, 362, 418, 435-437, 454, 460-461, 481-542, 550-551, 595, 606, 612-647, 703-704, 831-841, 874-877, 916-918, 963, 971, 989-998, 1000-1007, 1146-1147, 1190, 1299, 1306, 1359-1374, 1391-1424, 1484, 1487, 1502, 1520-1532, 1564, 1584-1585, 1587-1589, 1607, 1617-1623, 1649-1652, 1665-1670, 1680-1681, 1697-1706, 1743, 1959 |
| python/hsfs/core/deltastreamer\_jobconf.py                                       |       16 |        6 |     62% | 30, 37-44 |
| python/hsfs/core/distribution\_distance.py                                       |       54 |        2 |     96% |   165-166 |
| python/hsfs/core/distribution\_engine.py                                         |      196 |       25 |     87% |201, 207, 290, 296-302, 382-402, 442, 447, 452, 479, 482-483, 492, 498, 509 |
| python/hsfs/core/elasticsearch\_api.py                                           |       17 |        0 |    100% |           |
| python/hsfs/core/execution/\_\_init\_\_.py                                       |        2 |        0 |    100% |           |
| python/hsfs/core/expectation\_api.py                                             |       32 |       19 |     41% |46-61, 74-90, 100-114, 125-139, 149-162 |
| python/hsfs/core/expectation\_engine.py                                          |       25 |        2 |     92% |    61, 67 |
| python/hsfs/core/expectation\_suite\_api.py                                      |       53 |       39 |     26% |44-64, 77-100, 115-140, 150-168, 176-187 |
| python/hsfs/core/expectation\_suite\_engine.py                                   |       37 |        2 |     95% |    68, 82 |
| python/hsfs/core/explicit\_provenance.py                                         |      229 |      152 |     34% |35, 38, 41, 44, 57-63, 69, 75, 81, 84, 87, 98, 101, 109-123, 137-140, 149, 159, 175, 184, 188, 207, 210, 217-234, 238-244, 248-261, 265-282, 286-303, 307-352, 372-434, 439-486 |
| python/hsfs/core/external\_feature\_group\_engine.py                             |       65 |       18 |     72% |39, 101, 115-152, 225-227 |
| python/hsfs/core/feature\_descriptive\_statistics.py                             |      198 |       16 |     92% |120, 123-124, 140-141, 189, 198, 236, 239, 242, 272, 284, 290, 308, 320, 332 |
| python/hsfs/core/feature\_group\_api.py                                          |      164 |       64 |     61% |56-73, 87-104, 170-176, 184-186, 203-221, 263, 405-416, 440-451, 476-491, 509-521, 563-575, 598-615, 636-653, 677-694, 718-735 |
| python/hsfs/core/feature\_group\_base\_engine.py                                 |       93 |       23 |     75% |96, 110, 118, 122, 126, 141, 158-161, 178-181, 198-201, 218-221, 265 |
| python/hsfs/core/feature\_group\_engine.py                                       |      390 |       58 |     85% |135, 217-231, 266-267, 380, 393, 407-414, 501-535, 739-742, 757-758, 762-765, 769-772, 869-871, 884-886, 899-900, 940-941, 1015, 1027, 1066, 1084, 1151-1158, 1207, 1265, 1272 |
| python/hsfs/core/feature\_log\_commit\_job.py                                    |      377 |       83 |     78% |53-54, 156-178, 186-196, 219, 249, 258, 317-318, 320, 448-451, 588-595, 597-598, 624-626, 635-637, 669-710, 735, 739-749, 753 |
| python/hsfs/core/feature\_logging.py                                             |      132 |       19 |     86% |77, 131, 133, 138, 151-156, 171, 266-277, 282, 298 |
| python/hsfs/core/feature\_logging\_client.py                                     |       52 |       31 |     40% |34-37, 42-48, 62-69, 72-74, 81-85, 88, 99-103, 107-109 |
| python/hsfs/core/feature\_monitoring\_config.py                                  |      424 |       96 |     77% |57, 61, 65-67, 74-76, 79, 82, 93, 97, 100, 187-190, 261-263, 283, 288-293, 327, 333, 336, 339, 342, 435-445, 552, 555, 568, 586-592, 670, 673, 682-685, 705, 745, 784-797, 817, 843-848, 871-877, 898-903, 922, 943, 978-983, 1014, 1026, 1030, 1040-1052, 1064, 1070, 1076, 1082, 1130, 1132, 1134, 1148, 1150, 1175-1176, 1190, 1204, 1210, 1224, 1234, 1262, 1277 |
| python/hsfs/core/feature\_monitoring\_config\_api.py                             |       77 |       50 |     35% |63-70, 86-95, 108-114, 128-134, 150-156, 176-181, 191-197, 213-219, 233-240, 256-266, 290-318 |
| python/hsfs/core/feature\_monitoring\_config\_engine.py                          |      287 |       47 |     84% |170, 218, 352-374, 391-396, 405, 434-458, 474-476, 490, 536, 539, 543, 597, 755-770, 851, 955, 999-1002, 1008 |
| python/hsfs/core/feature\_monitoring\_result.py                                  |      101 |       21 |     79% |108, 111-130, 133, 136, 139-142, 148, 154, 160, 166, 172, 190 |
| python/hsfs/core/feature\_monitoring\_result\_api.py                             |       47 |       27 |     43% |62-69, 82-88, 108-116, 132-141, 155-161, 177-196 |
| python/hsfs/core/feature\_monitoring\_result\_engine.py                          |      217 |       37 |     83% |105, 158-178, 197, 280, 286, 317-323, 412, 463, 513, 534, 536, 538, 574-575, 614, 619, 812, 827-841 |
| python/hsfs/core/feature\_statistics\_config.py                                  |       52 |       10 |     81% |76-78, 82-90, 93, 96, 99 |
| python/hsfs/core/feature\_statistics\_result.py                                  |      100 |       25 |     75% |111-113, 117-136, 139, 142, 145-148, 154, 196 |
| python/hsfs/core/feature\_store\_activity\_api.py                                |       12 |       12 |      0% |     16-73 |
| python/hsfs/core/feature\_store\_api.py                                          |       12 |        3 |     75% |     32-34 |
| python/hsfs/core/feature\_view\_api.py                                           |      170 |       98 |     42% |71-72, 82-83, 105-129, 146-169, 174-180, 187-189, 194-196, 242, 272-285, 295-297, 306-309, 316-317, 328-332, 339-340, 345-348, 351-352, 357-361, 366-375, 399-413, 440-454, 467-476, 483-491, 498-506, 513-528, 538-545, 556-570 |
| python/hsfs/core/feature\_view\_engine.py                                        |      739 |      201 |     73% |128-130, 178-186, 195-203, 213, 242-243, 308, 435-441, 443-448, 450-457, 480-487, 490, 519, 667, 732-750, 754, 758, 777-778, 847-851, 908, 924, 933, 997, 1063, 1075-1081, 1084-1087, 1141-1155, 1182-1198, 1204, 1206, 1232, 1245-1246, 1258, 1302, 1313-1314, 1332-1337, 1362, 1374, 1380, 1386, 1392, 1400, 1410-1413, 1423, 1445-1450, 1469-1476, 1484-1485, 1556-1559, 1593-1596, 1665, 1796-1827, 1833-1836, 1947, 1953, 1981, 2328, 2332, 2367, 2375, 2380, 2385, 2432, 2444, 2449, 2462, 2465-2489, 2492-2498, 2507-2510, 2513-2518, 2521-2524, 2538-2551, 2576-2584, 2591-2600 |
| python/hsfs/core/files\_ingestion.py                                             |      309 |        7 |     98% |80, 82, 127, 391, 618, 620, 624 |
| python/hsfs/core/glue\_catalog.py                                                |      111 |       24 |     78% |80, 102, 116, 139, 147, 167, 192-204, 227, 274-278, 311, 313 |
| python/hsfs/core/gmail\_sync\_job.py                                             |       85 |        4 |     95% |80-81, 93, 214 |
| python/hsfs/core/great\_expectation\_engine.py                                   |       43 |        4 |     91% |75, 95-100 |
| python/hsfs/core/hosts\_api/\_\_init\_\_.py                                      |        2 |        2 |      0% |       5-6 |
| python/hsfs/core/hudi\_engine.py                                                 |      173 |       16 |     91% |172-178, 303, 325-330, 348-352, 361-365 |
| python/hsfs/core/iceberg\_engine.py                                              |      893 |      170 |     81% |105, 123, 131, 146-147, 156, 169, 179, 183, 186, 289-290, 322-330, 392, 394, 397-398, 406, 416-433, 550-558, 669, 671, 695, 704, 730, 750-779, 801, 809-835, 846-876, 941-957, 968, 1081, 1090-1098, 1166, 1178, 1194-1195, 1204, 1248-1249, 1371-1373, 1511, 1517-1530, 1540-1566, 1685-1689, 1695-1696, 1722, 1755, 1798, 1824-1826, 1835-1853, 1889-1890, 1899, 2052-2056, 2080-2089, 2091-2093 |
| python/hsfs/core/iceberg\_file\_io.py                                            |       20 |        0 |    100% |           |
| python/hsfs/core/incremental\_statistics\_engine.py                              |      168 |       10 |     94% |131-133, 172, 183, 223, 314-318, 321, 365, 375 |
| python/hsfs/core/inferred\_metadata.py                                           |       70 |        8 |     89% |54-56, 80, 96, 120, 141, 182 |
| python/hsfs/core/ingestion\_job/\_\_init\_\_.py                                  |        2 |        0 |    100% |           |
| python/hsfs/core/ingestion\_job\_conf/\_\_init\_\_.py                            |        2 |        0 |    100% |           |
| python/hsfs/core/inode/\_\_init\_\_.py                                           |        2 |        0 |    100% |           |
| python/hsfs/core/job/\_\_init\_\_.py                                             |        2 |        0 |    100% |           |
| python/hsfs/core/job\_api/\_\_init\_\_.py                                        |        2 |        0 |    100% |           |
| python/hsfs/core/job\_configuration/\_\_init\_\_.py                              |        2 |        0 |    100% |           |
| python/hsfs/core/job\_schedule/\_\_init\_\_.py                                   |        2 |        0 |    100% |           |
| python/hsfs/core/kafka\_api/\_\_init\_\_.py                                      |        2 |        0 |    100% |           |
| python/hsfs/core/kafka\_engine.py                                                |      405 |      146 |     64% |219, 290, 440-442, 482, 503, 542-555, 562-564, 573-574, 587-592, 603-620, 624-626, 642-647, 664-665, 678-787, 791-816, 821-823, 828-841, 846-850, 854-855, 867-885, 889-890, 898-918, 930, 972 |
| python/hsfs/core/keywords\_api/\_\_init\_\_.py                                   |        2 |        0 |    100% |           |
| python/hsfs/core/mail\_sync\_job.py                                              |      718 |       56 |     92% |268-274, 297, 303-304, 352-353, 403-405, 412-413, 443, 466, 486, 558-563, 594-601, 645, 652-658, 865, 909, 956-957, 979-980, 1157-1158, 1370-1371, 1378-1388, 1427, 1459-1460 |
| python/hsfs/core/monitoring\_window\_config.py                                   |      130 |       29 |     78% |49, 53-55, 63, 67, 70, 152-153, 168-169, 174, 177, 180, 186, 197, 203-214, 231, 236-240, 257, 280, 289 |
| python/hsfs/core/monitoring\_window\_config\_engine.py                           |      252 |       41 |     84% |52, 79, 88, 133, 170, 234, 247-255, 268, 355-402, 746-757, 797-798, 921, 964, 982 |
| python/hsfs/core/multi\_table\_ingestion.py                                      |      156 |        7 |     96% |72, 263-264, 273, 320, 336, 412 |
| python/hsfs/core/online\_ingestion.py                                            |      172 |       12 |     93% |120, 125, 128-133, 138-139, 147, 155, 176, 211, 346 |
| python/hsfs/core/online\_ingestion\_api.py                                       |       14 |        7 |     50% |52-64, 93-104 |
| python/hsfs/core/online\_ingestion\_failure.py                                   |       62 |        2 |     97% |  129, 132 |
| python/hsfs/core/online\_ingestion\_result.py                                    |       40 |       13 |     68% |64-75, 83, 95, 101 |
| python/hsfs/core/online\_store\_rest\_client\_api.py                             |       58 |       31 |     47% |38-53, 101-105, 151-155, 171-178, 199-206 |
| python/hsfs/core/online\_store\_rest\_client\_engine.py                          |      316 |      107 |     66% |59-69, 77-92, 106-109, 111-115, 119-127, 177, 219, 275, 296, 335, 367, 437-440, 510-513, 525, 529, 540, 591-659, 716, 734, 738, 747-751, 765, 779, 783, 797, 814, 825, 830, 834, 838, 842, 846, 864 |
| python/hsfs/core/online\_store\_sql\_engine.py                                   |      497 |      284 |     43% |67-70, 85-86, 92, 99-100, 127, 177, 206-257, 270-292, 302-332, 346-367, 375, 436, 438, 458-464, 493, 495, 515-521, 535, 550, 558-597, 602-610, 619-633, 644-651, 659-710, 716-767, 776-788, 805-812, 882-885, 893-894, 897, 903-905, 908-919, 922, 925-936, 951-953, 963-970, 976-992, 1000-1022, 1025, 1037-1042, 1052-1067, 1080-1082, 1103, 1105, 1116-1120, 1124, 1129, 1133, 1144, 1151, 1165, 1170, 1174-1176, 1183, 1188, 1197, 1201-1218, 1222, 1226, 1230, 1234, 1238, 1242 |
| python/hsfs/core/opensearch/\_\_init\_\_.py                                      |        3 |        0 |    100% |           |
| python/hsfs/core/opensearch\_api/\_\_init\_\_.py                                 |        3 |        3 |      0% |       5-7 |
| python/hsfs/core/outlook\_sync\_job.py                                           |      136 |        5 |     96% |117, 267, 311, 319, 323 |
| python/hsfs/core/partition\_grains.py                                            |       26 |        1 |     96% |        67 |
| python/hsfs/core/partition\_transforms.py                                        |      163 |        7 |     96% |261, 405, 410, 435-438 |
| python/hsfs/core/project\_api/\_\_init\_\_.py                                    |        2 |        2 |      0% |       5-6 |
| python/hsfs/core/query\_constructor\_api.py                                      |       10 |        5 |     50% |     24-32 |
| python/hsfs/core/restricted\_access\_api.py                                      |       38 |        9 |     76% |85, 113-119, 151-157 |
| python/hsfs/core/schema\_validation.py                                           |      157 |       11 |     93% |39, 106, 114, 167-175, 282 |
| python/hsfs/core/search\_api.py                                                  |        3 |        0 |    100% |           |
| python/hsfs/core/services\_api/\_\_init\_\_.py                                   |        2 |        2 |      0% |       5-6 |
| python/hsfs/core/share\_api.py                                                   |       78 |       78 |      0% |    20-289 |
| python/hsfs/core/sharepoint\_api.py                                              |       40 |        2 |     95% |    30, 33 |
| python/hsfs/core/sharepoint\_sync.py                                             |      305 |       28 |     91% |230, 288, 441, 491, 503, 521, 527, 533, 557, 569, 581, 587, 593, 599, 605, 611, 634-636, 652, 664, 670, 676, 682, 688, 694, 712, 718, 724 |
| python/hsfs/core/spine\_group\_engine.py                                         |       17 |       11 |     35% |     24-49 |
| python/hsfs/core/statistics\_api.py                                              |      102 |       45 |     56% |44-53, 93-122, 153-175, 210-225, 250-259, 281-300, 313, 363, 407, 411, 415, 419, 423 |
| python/hsfs/core/statistics\_comparison\_config.py                               |      116 |        9 |     92% |124-126, 151, 154, 157-162, 166 |
| python/hsfs/core/statistics\_comparison\_result.py                               |       53 |       15 |     72% |55-57, 61, 70, 73, 76-79, 85, 91, 97, 103, 109 |
| python/hsfs/core/statistics\_engine.py                                           |      143 |        7 |     95% |160, 162, 249, 446-447, 609, 656 |
| python/hsfs/core/storage\_connector\_api.py                                      |      107 |       33 |     69% |162, 169, 228-238, 244-245, 259, 266, 273, 285, 295, 302, 309, 317-327, 334-346, 364-384, 403-423 |
| python/hsfs/core/tag\_schemas\_api/\_\_init\_\_.py                               |        2 |        2 |      0% |       5-6 |
| python/hsfs/core/tags\_api/\_\_init\_\_.py                                       |        2 |        0 |    100% |           |
| python/hsfs/core/training\_dataset\_api.py                                       |       59 |       40 |     32% |31-40, 53-63, 71-81, 88-94, 102-114, 132-143, 174-185, 207-219, 231-241 |
| python/hsfs/core/training\_dataset\_engine.py                                    |       64 |        1 |     98% |       183 |
| python/hsfs/core/training\_dataset\_job\_conf.py                                 |       37 |       14 |     62% |25-28, 32, 36, 40, 44, 48, 52, 56, 60, 63, 66 |
| python/hsfs/core/transformation\_execution\_dag.py                               |      179 |       25 |     86% |78, 200, 209-220, 262, 327-328, 346-360 |
| python/hsfs/core/transformation\_function\_api.py                                |       26 |       16 |     38% |42-51, 80-95, 108-118 |
| python/hsfs/core/transformation\_function\_engine.py                             |      557 |       86 |     85% |221-222, 230-240, 264, 295-299, 321, 326-339, 373-375, 396, 410, 848, 890-891, 900, 905-910, 917-923, 988, 990, 1045-1065, 1078-1094, 1174-1184, 1239, 1344-1350, 1357, 1363-1364, 1420-1429, 1543, 1662-1667, 1719, 1804-1809, 1842 |
| python/hsfs/core/transformation\_telemetry.py                                    |      141 |       10 |     93% |152, 217, 250-251, 254-256, 324-325, 333-334 |
| python/hsfs/core/type\_systems.py                                                |        2 |        0 |    100% |           |
| python/hsfs/core/util\_sql.py                                                    |       38 |       21 |     45% |37-74, 91-106 |
| python/hsfs/core/validation\_report\_api.py                                      |       34 |       21 |     38% |44-65, 75-87, 95-113, 123-140 |
| python/hsfs/core/validation\_report\_engine.py                                   |       41 |        5 |     88% |59, 84-86, 110 |
| python/hsfs/core/validation\_result\_api.py                                      |       12 |        4 |     67% |     50-64 |
| python/hsfs/core/validation\_result\_engine.py                                   |       33 |        3 |     91% |78, 82, 119 |
| python/hsfs/core/variable\_api/\_\_init\_\_.py                                   |        2 |        0 |    100% |           |
| python/hsfs/core/vector\_db\_client.py                                           |      321 |       64 |     80% |99-102, 117, 142-146, 150, 210, 310, 370, 381, 405, 441-443, 475, 501-507, 516, 526, 551, 601, 628-629, 642-661, 681-695, 698-705, 712, 718-727, 731, 735, 739-749, 753 |
| python/hsfs/core/vector\_server.py                                               |      920 |      352 |     62% |114, 145, 299, 304, 312-321, 334, 441-450, 460, 505, 532-597, 602-604, 620, 623, 626, 638-640, 661, 664-674, 825-834, 854-856, 878, 881, 884, 900-902, 933, 938, 1052, 1076, 1121, 1128, 1171-1175, 1249, 1262-1264, 1330-1335, 1341-1352, 1364-1388, 1437, 1439-1441, 1443-1445, 1448, 1469, 1478, 1484, 1494, 1498, 1503, 1545-1574, 1593-1625, 1648-1708, 1744-1817, 1838-1842, 1871, 1878, 1881-1885, 1888-1890, 1894, 1896, 1898, 1900, 1915, 1917, 1922, 1931, 1935-1937, 1958-1979, 2006-2032, 2053-2079, 2088, 2095, 2104-2124, 2141-2142, 2147-2148, 2152-2153, 2157, 2212, 2230, 2315, 2337, 2349-2361, 2374-2419, 2450-2467, 2501, 2534, 2538-2540, 2544-2548, 2550, 2553, 2557, 2566, 2605, 2618-2623, 2628-2633, 2644-2649, 2652, 2721-2725, 2741, 2755, 2764, 2804-2818, 2824-2835, 2847, 2855, 2863, 2868, 2873, 2879-2897 |
| python/hsfs/decorators/\_\_init\_\_.py                                           |        8 |        0 |    100% |           |
| python/hsfs/embedding.py                                                         |      155 |       40 |     74% |48, 61-63, 71, 79-100, 103, 106, 146-154, 171, 177, 183, 217, 225-232, 235, 314-318, 348-350, 354-355, 393, 401, 408 |
| python/hsfs/engine/\_\_init\_\_.py                                               |       45 |        5 |     89% |34, 41, 45, 49-50 |
| python/hsfs/engine/python.py                                                     |     1065 |      116 |     89% |181, 334, 338, 370-379, 382, 445-446, 487-493, 521, 523-525, 529, 564, 570, 596, 602, 658-662, 684, 760, 803-814, 819, 822, 841, 867-871, 1037-1043, 1136-1142, 1223, 1288-1291, 1321, 1324-1325, 1353-1354, 1380, 1401, 1417, 1598, 1732-1736, 1849-1850, 1888, 1937, 2003, 2022, 2025, 2187, 2230, 2264-2265, 2335, 2384, 2456, 2476-2477, 2527, 2596, 2618, 2636-2639, 2670, 2682-2686, 2931, 3275, 3279-3280, 3305-3309, 3311-3319, 3335-3336, 3342-3343, 3386, 3425-3426 |
| python/hsfs/engine/spark.py                                                      |     1115 |      239 |     79% |100-105, 191-192, 209-210, 217-219, 231-237, 258, 266, 296-304, 312, 377-378, 400-410, 419, 466-474, 582, 591-595, 602-634, 672-682, 721, 740-741, 744, 826-833, 1157-1158, 1300, 1333-1337, 1357-1386, 1389-1406, 1409-1438, 1574, 1579, 1598-1650, 1676, 1716, 1781-1782, 1840, 1857, 1881, 1899, 1917-1959, 2038, 2052-2071, 2075-2082, 2226, 2230, 2264, 2274-2275, 2299-2300, 2322-2323, 2326, 2409-2415, 2501-2511, 2735, 2765-2771, 2918, 2926-2940, 2944, 3067-3068, 3074-3075, 3081-3082, 3088-3089, 3102-3103, 3106, 3121 |
| python/hsfs/engine/spark\_metrics.py                                             |      115 |       26 |     77% |48-54, 78-79, 99-102, 107, 110, 128-129, 162, 185-194 |
| python/hsfs/engine/spark\_no\_metastore.py                                       |       14 |        5 |     64% | 37-47, 51 |
| python/hsfs/expectation\_suite.py                                                |      250 |       73 |     71% |53, 86, 101, 195, 241, 260, 271-276, 288, 295-310, 347, 381-385, 435-444, 474-487, 509-513, 520, 523-541, 551, 561-563, 575, 585, 595-597, 615-617, 642, 659, 663 |
| python/hsfs/feature.py                                                           |      182 |       11 |     94% |161, 201, 221, 237, 267, 300, 304, 314, 330, 368, 398 |
| python/hsfs/feature\_group.py                                                    |     1594 |      362 |     77% |172, 312, 345, 351, 698, 910, 1042, 1070, 1093, 1119, 1131, 1154, 1168, 1182, 1195, 1212, 1230-1232, 1247, 1263, 1282, 1299, 1317-1329, 1344-1356, 1372, 1388, 1430-1432, 1452-1454, 1471-1473, 1513-1515, 1538-1540, 1567-1569, 1635-1637, 1669-1670, 1710-1725, 1759-1762, 1794-1795, 1817-1835, 1871-1874, 1917-1935, 1970-1975, 2029, 2046, 2051, 2060, 2080-2082, 2116, 2149-2151, 2202-2223, 2275-2283, 2345-2350, 2368, 2375, 2426-2431, 2486-2491, 2560-2582, 2659, 2694, 2710, 2737, 2741, 2756, 2776, 2801, 2816, 2829, 2845, 2870-2871, 2919-2920, 2958-2959, 2984-2991, 3016, 3040, 3090, 3108-3110, 3140, 3194, 3222, 3255, 3265, 3275, 3317-3318, 3325, 3358, 3367, 3370-3398, 3407, 3413-3422, 3459, 3481, 3529-3530, 3558-3559, 3823, 3933, 3938-3943, 4005-4007, 4177, 4182, 4186, 4217, 4220-4224, 4274, 4334-4343, 4370-4374, 4467, 4471, 4475, 4555, 4742, 4751, 5010-5030, 5077, 5160, 5168, 5273, 5334, 5338, 5344, 5383, 5413, 5519, 5550, 5567, 5795-5797, 5821-5849, 5864, 5868, 5883, 5893, 5897-5898, 5908, 5916, 5931, 5948, 6008, 6014, 6016, 6021, 6025, 6029, 6249, 6271, 6278-6286, 6312, 6318, 6322, 6329-6332, 6349-6362, 6368-6373, 6397-6404, 6548-6549, 6640-6670, 6699-6700, 6820, 6838, 6847, 6871-6875, 6878, 6908-6912, 6968-6977, 6989, 6996, 7004-7012, 7015, 7046, 7048, 7095, 7245-7246, 7274-7275, 7314, 7324-7327, 7339-7341, 7344-7348, 7351, 7354 |
| python/hsfs/feature\_group\_commit.py                                            |       84 |       15 |     82% |61-64, 67, 70, 113, 121, 125, 129, 133, 137, 141, 149, 153 |
| python/hsfs/feature\_group\_writer.py                                            |       17 |        0 |    100% |           |
| python/hsfs/feature\_logger.py                                                   |       17 |        3 |     82% |43, 52, 57 |
| python/hsfs/feature\_logger\_async.py                                            |      104 |       33 |     68% |52-59, 108-117, 127, 130, 158-159, 165-166, 188-196, 199-202, 205, 217-219 |
| python/hsfs/feature\_store.py                                                    |      367 |      101 |     72% |203, 222-227, 274, 276, 302, 331-348, 372, 409-410, 436-448, 470, 609-611, 637-639, 657-659, 700, 725, 745, 1003, 1288-1289, 1478-1521, 1701-1705, 1711, 1866-1884, 1981-1987, 2041, 2149, 2170, 2301-2330, 2484, 2520-2522, 2526-2529, 2571-2577, 2598, 2622, 2653-2657, 2678, 2702, 2732, 2744, 2834, 2892, 2950, 3008, 3063, 3085 |
| python/hsfs/feature\_store\_activity.py                                          |       94 |       94 |      0% |    16-183 |
| python/hsfs/feature\_view.py                                                     |     1139 |      298 |     74% |242, 377, 507-509, 538, 634-640, 679, 684-687, 823, 871, 1065, 1072, 1127, 1154-1164, 1334, 1341, 1413, 1488-1490, 1505-1535, 1599-1610, 1618-1630, 1860, 1887, 1911, 1934, 1948, 1962, 1975, 1992, 2010-2012, 2027, 2044, 2064-2068, 2086-2091, 2112, 2138, 2148, 2376-2417, 2695-2742, 3008-3064, 3581, 3848, 4020-4035, 4112-4131, 4156-4162, 4194, 4235, 4271, 4305, 4328, 4350, 4370, 4391, 4414, 4438-4440, 4461, 4494, 4521-4523, 4547-4549, 4576-4578, 4602-4604, 4657-4665, 4675-4707, 4754-4759, 4811-4816, 4878-4900, 4972-4985, 5171-5172, 5234, 5253, 5309, 5332, 5339, 5495, 5536-5539, 5595-5599, 5619, 5628-5635, 5794-5813, 5914, 5973, 5999, 6014, 6038, 6072-6073, 6096-6106, 6280-6283, 6288-6301, 6356, 6394, 6410, 6435, 6517, 6620, 6631, 6672, 6675-6681, 6712-6714, 6755-6757, 6779-6781, 6945, 6949, 6985, 7000, 7004-7021 |
| python/hsfs/ge\_expectation.py                                                   |      101 |       13 |     87% |40, 68, 120, 123, 126, 144, 158-161, 171, 186, 201 |
| python/hsfs/ge\_validation\_result.py                                            |      146 |       18 |     88% |52, 111, 157, 167, 182, 193, 199, 214, 233, 273, 286, 292, 295-301 |
| python/hsfs/hopsworks\_udf.py                                                    |      520 |       18 |     97% |87, 185, 449-451, 501-504, 524, 636, 796, 909, 915, 1100, 1124, 1142, 1144, 1374, 1671 |
| python/hsfs/online\_config.py                                                    |       91 |        1 |     99% |       137 |
| python/hsfs/serving\_key.py                                                      |       60 |        6 |     90% |57, 96, 98, 108, 123, 128 |
| python/hsfs/split\_statistics.py                                                 |       28 |        2 |     93% |    57, 65 |
| python/hsfs/statistics.py                                                        |      140 |       21 |     85% |93, 95, 97, 162, 166, 170, 173, 176, 188, 192-200, 214, 220, 226, 273 |
| python/hsfs/statistics\_config.py                                                |       89 |        6 |     93% |56, 68, 70, 121, 161, 164 |
| python/hsfs/storage\_connector.py                                                |     3067 |      369 |     88% |272, 448, 652, 691, 710-719, 737, 754-757, 769-780, 797-800, 812-824, 959, 995, 997, 999, 1015, 1017-1023, 1050, 1063, 1226-1234, 1277, 1282-1294, 1345, 1351-1352, 1389, 1832, 1865-1877, 1891, 1955, 2036, 2076, 2244, 2265, 2340, 2342-2343, 2382-2392, 2433, 2454, 2603, 2662, 2681, 2796, 2868, 2915-2924, 2931, 3023-3032, 3283-3292, 3299, 3301, 3332-3333, 3406, 3450-3459, 3550, 3567, 3650, 3785-3786, 3871-3882, 4029, 4129, 4442-4443, 4457, 4657-4664, 4730, 4735, 4740, 4745, 4750, 4755, 4760, 4784, 4788-4807, 4818-4842, 4870, 5007, 5090, 5123, 5128, 5131-5141, 5333, 5426, 5452, 5960, 5968, 5972, 5976, 5980, 5984, 5988, 5992, 5996, 6000, 6004, 6009, 6014, 6024, 6067, 6318, 6343-6347, 6354-6362, 6370, 6385-6479, 6491-6496, 6530-6535, 6541, 6547, 6553, 6559, 6565, 6571, 6586-6588, 6607-6609, 6613-6631, 6660, 6664, 6686, 6690, 6697, 6701, 6742-6750, 6755-6757, 6765, 6769, 6773, 6777, 6781, 6785, 6789, 6793, 6797, 6801, 6861, 6864, 6873, 6876, 6880, 6882, 6886, 6890, 6894-6896, 6913, 7092, 7108-7109, 7114-7115, 7168, 7201-7202, 7238, 7251, 7306, 7312, 7376, 7382, 7394, 7400, 7406, 7412, 7418, 7421, 7499, 7506, 7585, 7603, 7643, 7797, 7806, 7879, 7903, 7943, 8094, 8103, 8189, 8199, 8209, 8219, 8398, 8408, 8418, 8497 |
| python/hsfs/tag/\_\_init\_\_.py                                                  |        2 |        0 |    100% |           |
| python/hsfs/training\_dataset.py                                                 |      473 |      111 |     77% |247, 252-270, 279, 288, 297, 338, 363, 368, 378, 405, 423, 433, 435, 441, 461, 470, 481, 493, 502, 511, 520, 529, 538, 547, 556, 561, 565, 709-727, 768-774, 793-798, 803-824, 837, 853, 865, 880, 892, 907-908, 916-917, 936-941, 947-957, 959, 973, 979-988, 998, 1003, 1031, 1042, 1048, 1052, 1068, 1074, 1087, 1104, 1122-1124, 1142-1144, 1157, 1169, 1175-1183 |
| python/hsfs/training\_dataset\_feature.py                                        |       80 |        5 |     94% |59, 88, 163-166 |
| python/hsfs/training\_dataset\_split.py                                          |       54 |        7 |     87% |52, 60, 68, 76, 84, 87, 90 |
| python/hsfs/transformation\_function.py                                          |      155 |       15 |     90% |138, 169, 231-233, 241, 548, 575, 585, 616, 641-645 |
| python/hsfs/transformation\_statistics.py                                        |      139 |       16 |     88% |96, 102, 110, 116, 122, 128, 148, 172, 190, 204, 214, 220, 226, 238, 290, 297 |
| python/hsfs/usage.py                                                             |        2 |        0 |    100% |           |
| python/hsfs/user/\_\_init\_\_.py                                                 |        2 |        0 |    100% |           |
| python/hsfs/util.py                                                              |       77 |        5 |     94% |90, 115, 244-246 |
| python/hsfs/validation\_report.py                                                |      138 |       16 |     88% |72, 104, 148, 164, 174, 227, 244, 263, 281-287, 293, 296 |
| python/hsfs/version.py                                                           |        2 |        0 |    100% |           |
| python/hsml/\_\_init\_\_.py                                                      |       15 |        2 |     87% |    37, 44 |
| python/hsml/client/\_\_init\_\_.py                                               |        2 |        0 |    100% |           |
| python/hsml/client/auth/\_\_init\_\_.py                                          |        5 |        5 |      0% |       5-9 |
| python/hsml/client/base/\_\_init\_\_.py                                          |        2 |        2 |      0% |       5-6 |
| python/hsml/client/exceptions/\_\_init\_\_.py                                    |       24 |        0 |    100% |           |
| python/hsml/client/external/\_\_init\_\_.py                                      |        2 |        2 |      0% |       5-6 |
| python/hsml/client/hopsworks/\_\_init\_\_.py                                     |        2 |        2 |      0% |       5-6 |
| python/hsml/client/istio/\_\_init\_\_.py                                         |        2 |        0 |    100% |           |
| python/hsml/client/istio/base/\_\_init\_\_.py                                    |        2 |        2 |      0% |       5-6 |
| python/hsml/client/istio/external/\_\_init\_\_.py                                |        2 |        2 |      0% |       5-6 |
| python/hsml/client/istio/grpc/\_\_init\_\_.py                                    |        0 |        0 |    100% |           |
| python/hsml/client/istio/grpc/errors/\_\_init\_\_.py                             |        2 |        2 |      0% |       5-6 |
| python/hsml/client/istio/grpc/exceptions/\_\_init\_\_.py                         |        7 |        7 |      0% |      5-11 |
| python/hsml/client/istio/grpc/inference\_client/\_\_init\_\_.py                  |        4 |        4 |      0% |       5-8 |
| python/hsml/client/istio/hopsworks/\_\_init\_\_.py                               |        2 |        2 |      0% |       5-6 |
| python/hsml/client/istio/utils/\_\_init\_\_.py                                   |        0 |        0 |    100% |           |
| python/hsml/client/istio/utils/infer\_type.py                                    |        2 |        0 |    100% |           |
| python/hsml/client/istio/utils/numpy\_codec/\_\_init\_\_.py                      |        3 |        3 |      0% |       5-7 |
| python/hsml/connection.py                                                        |        2 |        0 |    100% |           |
| python/hsml/constants.py                                                         |        2 |        0 |    100% |           |
| python/hsml/core/\_\_init\_\_.py                                                 |        0 |        0 |    100% |           |
| python/hsml/core/dataset\_api/\_\_init\_\_.py                                    |        3 |        0 |    100% |           |
| python/hsml/core/explicit\_provenance.py                                         |      189 |       86 |     54% |65, 71, 77, 80, 87, 95-109, 138, 176, 186, 202, 205, 228-229, 249-286, 290-319, 335-356, 364-379, 384-409 |
| python/hsml/core/hdfs\_api.py                                                    |       21 |       14 |     33% |24-28, 52-76, 88 |
| python/hsml/core/huggingface\_api.py                                             |       30 |        9 |     70% |79, 81, 83, 85, 107-108, 123-125 |
| python/hsml/core/model\_api.py                                                   |       87 |       57 |     34% |40-50, 70-80, 108-124, 146-174, 182-191, 204-217, 228-239, 322-346, 365-389 |
| python/hsml/core/model\_registry\_api.py                                         |       24 |       16 |     33% | 27, 38-62 |
| python/hsml/core/model\_serving\_api.py                                          |       56 |       17 |     70% |47, 60-72, 81-82, 136-143 |
| python/hsml/core/openai\_client.py                                               |       23 |        0 |    100% |           |
| python/hsml/core/serving\_api.py                                                 |      318 |       93 |     71% |64-79, 91-101, 115-130, 146-157, 170-179, 242-245, 406-415, 512, 574, 612-620, 628-635, 648-656, 669-679, 775, 857-860, 871-879, 890-895, 934-957 |
| python/hsml/decorators/\_\_init\_\_.py                                           |        8 |        0 |    100% |           |
| python/hsml/default\_predictor.py                                                |      699 |       60 |     91% |94-96, 114-118, 127-129, 162-170, 210-211, 227, 358-359, 403, 409, 415-424, 429-430, 513, 614, 687-689, 741, 783, 814, 868, 1063-1064, 1080-1082, 1135, 1235-1237, 1569, 1571, 1574-1575, 1587, 1592-1593, 1606, 1610 |
| python/hsml/deployable\_component.py                                             |       56 |        5 |     91% |73, 95, 105, 115, 125 |
| python/hsml/deployable\_component\_logs.py                                       |       85 |        7 |     92% |114, 184, 189, 193, 198, 202, 205 |
| python/hsml/deployment.py                                                        |      565 |       67 |     88% |606, 613, 637-647, 654, 674-679, 711, 718, 727, 877-885, 985, 1049, 1242, 1272, 1293, 1299, 1309, 1347, 1373, 1379, 1391, 1397, 1401, 1411, 1421, 1425, 1431, 1441, 1453, 1457, 1463, 1467, 1477, 1481, 1487, 1491, 1497, 1501, 1507, 1511, 1517, 1521, 1540, 1544, 1550, 1554, 1560, 1566, 1572, 1576, 1761, 1765, 1801, 1805, 1808-1813 |
| python/hsml/deployment\_logging\_config.py                                       |      171 |       16 |     91% |124, 139, 144-150, 200, 235, 239, 263, 269, 273, 283, 293, 303, 313, 323 |
| python/hsml/deployment\_memory\_config.py                                        |      147 |       22 |     85% |109, 123, 165, 190, 212-214, 217, 248, 252, 262, 272, 278, 282, 292, 298, 302, 308, 312, 318, 322, 325 |
| python/hsml/deployment\_schema.py                                                |      881 |       44 |     95% |95, 113, 116, 237, 345-348, 361, 639-640, 733, 810-811, 876, 893, 915, 917, 948, 954, 956, 960, 1035, 1038, 1157, 1202, 1232, 1248, 1257, 1260, 1273, 1277, 1286, 1296, 1365, 1372-1374, 1380, 1498, 1588, 1710, 1777, 1889 |
| python/hsml/deployment\_tracing\_config.py                                       |      176 |       12 |     93% |88, 179-181, 184, 222, 232, 253, 284, 298, 312, 324 |
| python/hsml/deployment\_version.py                                               |      208 |       19 |     91% |219, 237, 255, 261, 267, 285, 336, 342, 348, 360, 366, 372, 378, 384, 390, 396, 417, 423, 426 |
| python/hsml/engine/\_\_init\_\_.py                                               |        0 |        0 |    100% |           |
| python/hsml/engine/local\_engine.py                                              |       53 |       33 |     38% |36-42, 45-46, 49, 58-76, 94-113, 116-118, 121-123, 126, 129-132 |
| python/hsml/engine/model\_engine.py                                              |      402 |      220 |     45% |82-102, 108-135, 145, 157-158, 168, 174-185, 203-232, 238-245, 258-278, 319-403, 416-539, 592-594, 612, 617, 663-664, 669, 681, 684-685, 717-724, 735-738, 740, 746, 753-754, 770-771, 781-782, 814-816, 840-865, 868-885, 898, 907, 917, 926, 935, 943, 960, 977 |
| python/hsml/engine/serving\_engine.py                                            |      799 |      226 |     72% |54-55, 121-123, 170, 179, 188, 196, 208, 210, 215-232, 250, 267, 284-286, 295, 297, 302-340, 383-422, 425-445, 448-479, 492-497, 500-501, 512-541, 547-554, 557-612, 634, 636, 638, 686-713, 729-742, 768, 820, 1046, 1053, 1064-1071, 1074-1101, 1295, 1455, 1465-1467, 1588, 1682, 1707, 1711, 1720, 1725-1760, 1774, 1779, 1787, 1793, 1931-1933 |
| python/hsml/inference\_batcher.py                                                |       77 |       10 |     87% |52, 83-85, 88, 108, 118, 128, 138, 141 |
| python/hsml/inference\_endpoint.py                                               |      103 |        5 |     95% |68, 138-140, 198 |
| python/hsml/inference\_logger.py                                                 |       66 |        8 |     88% |51, 93-95, 98, 114, 124, 127 |
| python/hsml/kafka\_topic/\_\_init\_\_.py                                         |        2 |        0 |    100% |           |
| python/hsml/llm/\_\_init\_\_.py                                                  |        0 |        0 |    100% |           |
| python/hsml/llm/model.py                                                         |        8 |        2 |     75% |     72-73 |
| python/hsml/llm/predictor.py                                                     |       14 |        0 |    100% |           |
| python/hsml/llm/signature.py                                                     |       13 |        4 |     69% |     79-94 |
| python/hsml/model.py                                                             |      359 |       50 |     86% |144-149, 155-170, 302, 343, 559, 592-593, 667, 698, 713, 742-745, 807-815, 861, 892, 902, 912, 922, 932, 942, 952, 956, 966, 976, 980, 986, 990, 1002, 1012, 1024, 1034, 1044, 1062, 1071, 1077, 1081, 1089 |
| python/hsml/model\_registry.py                                                   |      201 |       26 |     87% |82-83, 103-108, 136, 163-172, 178, 184, 190, 323, 328, 342, 369, 421, 436, 448, 454, 460, 466, 472, 478, 481-486 |
| python/hsml/model\_schema.py                                                     |       21 |        5 |     76% |60, 67, 70-76 |
| python/hsml/model\_serving.py                                                    |      530 |       28 |     95% |43-44, 154, 202, 211-219, 228, 267, 582, 826, 907, 1400, 1409, 1559, 1850, 1880, 1887, 1897, 1902-1903, 1930, 1932, 1934, 1936, 1938 |
| python/hsml/predictor.py                                                         |      896 |       78 |     91% |68, 147, 255, 446, 466, 519-521, 674, 833, 843, 853, 863-864, 874, 878, 913, 923, 937, 947, 957, 973, 977, 991, 1005, 1021, 1033, 1045, 1055, 1065, 1075, 1113-1116, 1153, 1189, 1209, 1225, 1229, 1239, 1276, 1286, 1453, 1463-1477, 1501-1506, 1528, 1558, 1592-1594, 1616, 1648, 1650, 1654, 1677-1678, 1688, 1709-1710, 1740, 1745-1746, 1778, 1787, 1817 |
| python/hsml/predictor\_state.py                                                  |       87 |       14 |     84% |53, 83-103, 160 |
| python/hsml/predictor\_state\_condition.py                                       |       50 |        7 |     86% |42, 62-64, 67, 70, 97 |
| python/hsml/python/\_\_init\_\_.py                                               |        0 |        0 |    100% |           |
| python/hsml/python/endpoint.py                                                   |       10 |        0 |    100% |           |
| python/hsml/python/feature\_view\_endpoint.py                                    |        9 |        1 |     89% |        32 |
| python/hsml/python/model.py                                                      |        8 |        0 |    100% |           |
| python/hsml/python/predictor.py                                                  |        9 |        5 |     44% |     25-33 |
| python/hsml/python/signature.py                                                  |       13 |        0 |    100% |           |
| python/hsml/resources.py                                                         |      196 |       10 |     95% |57, 81, 107, 132, 186, 220, 269, 273, 319, 329 |
| python/hsml/scaling\_config.py                                                   |      389 |       32 |     92% |98, 102, 124, 184, 297, 480-482, 486, 536, 553-562, 595, 608, 653, 669, 689, 727, 737, 747, 757, 767, 785, 820, 834, 866, 881 |
| python/hsml/schema.py                                                            |       30 |        3 |     90% |72, 79, 82 |
| python/hsml/sklearn/\_\_init\_\_.py                                              |        0 |        0 |    100% |           |
| python/hsml/sklearn/model.py                                                     |        8 |        0 |    100% |           |
| python/hsml/sklearn/predictor.py                                                 |        7 |        0 |    100% |           |
| python/hsml/sklearn/signature.py                                                 |       13 |        4 |     69% |     79-94 |
| python/hsml/tag/\_\_init\_\_.py                                                  |        2 |        0 |    100% |           |
| python/hsml/tensorflow/\_\_init\_\_.py                                           |        0 |        0 |    100% |           |
| python/hsml/tensorflow/model.py                                                  |        8 |        2 |     75% |     72-73 |
| python/hsml/tensorflow/predictor.py                                              |        9 |        5 |     44% |     25-33 |
| python/hsml/tensorflow/signature.py                                              |       13 |        4 |     69% |     79-94 |
| python/hsml/torch/\_\_init\_\_.py                                                |        0 |        0 |    100% |           |
| python/hsml/torch/model.py                                                       |        8 |        2 |     75% |     72-73 |
| python/hsml/torch/predictor.py                                                   |        9 |        5 |     44% |     25-33 |
| python/hsml/torch/signature.py                                                   |       13 |        4 |     69% |     79-94 |
| python/hsml/transformer.py                                                       |       94 |        9 |     90% |33, 79, 138-141, 171, 179, 185 |
| python/hsml/triton/\_\_init\_\_.py                                               |        0 |        0 |    100% |           |
| python/hsml/triton/model.py                                                      |        8 |        2 |     75% |     72-73 |
| python/hsml/triton/predictor.py                                                  |       22 |        0 |    100% |           |
| python/hsml/triton/signature.py                                                  |       13 |        4 |     69% |     82-97 |
| python/hsml/util/\_\_init\_\_.py                                                 |       19 |       19 |      0% |      5-23 |
| python/hsml/utils/\_\_init\_\_.py                                                |        0 |        0 |    100% |           |
| python/hsml/utils/local\_paths.py                                                |       50 |        1 |     98% |       133 |
| python/hsml/utils/schema/\_\_init\_\_.py                                         |        0 |        0 |    100% |           |
| python/hsml/utils/schema/column.py                                               |        7 |        0 |    100% |           |
| python/hsml/utils/schema/columnar\_schema.py                                     |       61 |        0 |    100% |           |
| python/hsml/utils/schema/tensor.py                                               |        8 |        0 |    100% |           |
| python/hsml/utils/schema/tensor\_schema.py                                       |       34 |        0 |    100% |           |
| python/hsml/version.py                                                           |        2 |        2 |      0% |     17-22 |
| **TOTAL**                                                                        | **65175** | **13725** | **79%** |           |


## Setup coverage badge

Below are examples of the badges you can use in your main branch `README` file.

### Direct image

[![Coverage badge](https://raw.githubusercontent.com/logicalclocks/hopsworks-api/python-coverage-comment-action-data/badge.svg)](https://htmlpreview.github.io/?https://github.com/logicalclocks/hopsworks-api/blob/python-coverage-comment-action-data/htmlcov/index.html)

This is the one to use if your repository is private or if you don't want to customize anything.

### [Shields.io](https://shields.io) Json Endpoint

[![Coverage badge](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/logicalclocks/hopsworks-api/python-coverage-comment-action-data/endpoint.json)](https://htmlpreview.github.io/?https://github.com/logicalclocks/hopsworks-api/blob/python-coverage-comment-action-data/htmlcov/index.html)

Using this one will allow you to [customize](https://shields.io/endpoint) the look of your badge.
It won't work with private repositories. It won't be refreshed more than once per five minutes.

### [Shields.io](https://shields.io) Dynamic Badge

[![Coverage badge](https://img.shields.io/badge/dynamic/json?color=brightgreen&label=coverage&query=%24.message&url=https%3A%2F%2Fraw.githubusercontent.com%2Flogicalclocks%2Fhopsworks-api%2Fpython-coverage-comment-action-data%2Fendpoint.json)](https://htmlpreview.github.io/?https://github.com/logicalclocks/hopsworks-api/blob/python-coverage-comment-action-data/htmlcov/index.html)

This one will always be the same color. It won't work for private repos. I'm not even sure why we included it.

## What is that?

This branch is part of the
[python-coverage-comment-action](https://github.com/marketplace/actions/python-coverage-comment)
GitHub Action. All the files in this branch are automatically generated and may be
overwritten at any moment.