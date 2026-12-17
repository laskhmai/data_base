I went through the framework and got an idea of the overall flow. As per my understanding, inventory and metrics run independently, and we are using Resource Graph to fetch the resources and Azure Monitor API to collect the metrics.

For now, we have sample configurations for VMs and Storage Accounts, and we are saving the output in JSONL files. I also checked the Prefect and Databricks flow.

Please correct me if I missed anything. Whenever you are free, we can connect and discuss how we can use our existing metrics YAML and integrate it with Databricks tables.