# MarketPulse Terraform IaC

Manages Confluent Cloud Kafka topics, Schema Registry `FULL` compatibility subjects, and Databricks Lakeflow secret scope entries.

## Usage

```powershell
cd infra/terraform
Copy-Item terraform.tfvars.example terraform.tfvars
# Fill in your actual Confluent Cloud & Databricks values in terraform.tfvars

terraform init
terraform plan
terraform apply
```

If topics or the `marketpulse` Databricks secret scope already exist in your cloud account, import them before `apply`:

```powershell
terraform import 'confluent_kafka_topic.marketpulse_topics["trades.raw"]' lkc-xxxxxx/trades.raw
terraform import databricks_secret_scope.marketpulse marketpulse
```

