Hi Nate, the user was initially facing an issue with the existing Function App settings. I suggested upgrading the module to 5.2.0 and passing ignore-app-settings = true to retain the existing app settings.

However, after upgrading the module, the plan is showing 12 to add, 7 to change and 12 to destroy. I checked the plan, and the diagnostic settings are getting replaced because the target_resource_id is becoming known after apply.

Could you please suggest how we can avoid these replacements and retain the existing resources while upgrading the module? Is there any recommended approach to handle this without destroying the existing resources?