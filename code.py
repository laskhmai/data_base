for_each = (
  var.env == "dev" ? local.npe.windows-functionapp :
  var.env == "qa" ? local.qa.windows-functionapp :
  local.prd.windows-functionapp
)


for_each = (
  var.env == "dev" ? local.npe.servicebus :
  var.env == "qa" ? local.qa.servicebus :
  local.prd.servicebus
)