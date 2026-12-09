Hi, I checked with the module team, and they identified three issues:

1. For diagnostic settings, use the functionappwindows-id output directly from the module instead of using the data block.
2. The JFrog setup resources are getting recreated due to App Service Plan-related changes, which should be fine as per the module team.
3. The app settings are being updated outside Terraform. The suggested workaround is to back up the existing app settings, run the deployment and add them back afterward.

Please make the suggested changes and rerun the plan for validation before proceeding with the apply.