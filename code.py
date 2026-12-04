name: infra-qa-apply-workflow

on:
  workflow_dispatch:

  pull_request:
    types:
      - closed
    branches:
      - QA
    paths:
      - "infrastructure/**"
      - ".github/workflows/build_qa_infra_plan_workflow.yaml"
      - ".github/workflows/deploy_qa_infra_apply_workflow.yaml"

jobs:
  Deploy-QA-Infrastructure:
    if: |
      (github.event_name == 'workflow_dispatch' &&
       github.ref == 'refs/heads/QA') ||
      (github.event_name == 'pull_request' &&
       github.event.pull_request.merged == true)

    environment: QA
    name: QA Terraform Apply Infra Workflow
    runs-on: humana-internal-cld3

    env:
      GH_TOKEN: ${{ github.token }}
      SPN_CLIENT_ID: ${{ secrets.SPN_CLIENT_ID }}
      SPN_CLIENT_SECRET: ${{ secrets.SPN_CLIENT_SECRET }}
      SPN_TENANT_ID: ${{ secrets.SPN_TENANT_ID }}
      TF_WORKSPACE_NAME: ${{ vars.TF_WORKSPACE_NAME }}
      TF_VAR_env: ${{ vars.ENV }}

    steps:
      - uses: actions/checkout@v2

      - name: Validate QA Configuration
        run: |
          test "$TF_VAR_env" = "qa"
          test -n "$TF_WORKSPACE_NAME"

      - uses: actions/checkout@v2
        name: Tfc Init Plan Action Checkout
        with:
          repository: Cloud-3-0-EMU/tfc-init-plan
          token: ${{ secrets.GH_TOKEN }}
          path: .github/actions

      - uses: ./.github/actions/tfc_init_plan_action
        name: Tfc Init Plan Action
        with:
          backend: "tfc"
          workspace: $TF_WORKSPACE_NAME
          working-directory: "./infrastructure"

      - name: TFC Login
        uses: hashicorp/setup-terraform@v1
        with:
          cli_config_credentials_hostname: 'app.terraform.io'
          cli_config_credentials_token: ${{ secrets.TFC_TOKEN_NPE }}
          terraform_wrapper: false

      - name: Setup Remote Backend Config
        working-directory: "./infrastructure"
        run: |
          cat > config.remote.tfbackend <<EOT
          workspaces { name = "$TF_WORKSPACE_NAME" }
          hostname = "app.terraform.io"
          organization = "humanaprd"
          EOT

      - name: TFC Init and Plan
        working-directory: "./infrastructure"
        run: |
          terraform init -backend-config=config.remote.tfbackend
          terraform plan