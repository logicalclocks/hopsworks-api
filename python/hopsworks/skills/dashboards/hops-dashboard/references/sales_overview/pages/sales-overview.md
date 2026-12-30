---
title: Sales overview
description: Net revenue, orders and accounts of Pipeworks Supply, by month, region, segment and product.
---
{@partial "header.md"}
{@partial "pipeworks-filter-bar.md"}
{@partial "pipeworks-kpis.md"}

<LineChart id=revenue_by_month title="Net revenue by month" metric=net_revenue x=month />

<Grid cols=2>
<Waterfall id=revenue_change_by_region title="Change in net revenue by region" subtitle="The last 12 months against the 12 before; follows Segment and Region, not Period" metric=net_revenue by=region months=12 filters=segment,region />
<Custom id=trade_vs_rest component=tornado_chart filters=period,region />
</Grid>

<PivotTable id=products_by_quarter title="Products: net revenue by quarter" metric=net_revenue rows=category,product columns=quarter />
