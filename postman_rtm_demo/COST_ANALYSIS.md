# Cost analysis — list prices

List prices from `system.billing.list_prices` (this workspace, USD, December
2026):

| SKU | $/DBU |
|---|---|
| All-purpose classic compute (`ENTERPRISE_ALL_PURPOSE_COMPUTE`) | 0.65 |
| Jobs classic compute (`ENTERPRISE_JOBS_COMPUTE`) | 0.20 |
| Lakebase (`ENTERPRISE_DATABASE_SERVERLESS_COMPUTE_US_EAST_N_VIRGINIA`) | 0.52 |
| Lakehouse serverless — SDP pipelines (`ENTERPRISE_LAKEHOUSE_SERVERLESS_COMPUTE_US_EAST_N_VIRGINIA`) | 0.70 |
| Apps serverless (`ENTERPRISE_ALL_PURPOSE_SERVERLESS_COMPUTE_US_EAST_N_VIRGINIA`) | 0.95 |

EC2 on-demand (us-east-1, published): c7i.4xlarge $0.68/h, c7i.2xlarge
$0.34/h, t3.medium $0.042/h.

Reproduce:

```sql
SELECT sku_name, pricing.default AS usd_per_dbu
FROM system.billing.list_prices
WHERE sku_name IN (
  'ENTERPRISE_ALL_PURPOSE_COMPUTE',
  'ENTERPRISE_JOBS_COMPUTE',
  'ENTERPRISE_DATABASE_SERVERLESS_COMPUTE_US_EAST_N_VIRGINIA',
  'ENTERPRISE_LAKEHOUSE_SERVERLESS_COMPUTE_US_EAST_N_VIRGINIA',
  'ENTERPRISE_ALL_PURPOSE_SERVERLESS_COMPUTE_US_EAST_N_VIRGINIA')
  AND price_end_time IS NULL;
```
