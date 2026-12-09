# MarketPulse Terraform IaC

Manages Confluent Cloud Kafka topics, Schema Registry `FULL` compatibility subjects, and Databricks Lakeflow secret scope entries.

## Usage

```powershell
cd infra/terraform
Copy-Item terraform.tfvars.example terraform.tfvars
Copy-Item backend.hcl.example backend.hcl
# Fill in your actual Confluent Cloud, Databricks, and S3 remote-state values

terraform init -backend-config=backend.hcl
terraform plan
terraform apply
```

If topics or the `marketpulse` Databricks secret scope already exist in your cloud account, import them before `apply`:

```powershell
terraform import 'confluent_kafka_topic.marketpulse_topics["trades.raw"]' lkc-xxxxxx/trades.raw
terraform import databricks_secret_scope.marketpulse marketpulse
```

