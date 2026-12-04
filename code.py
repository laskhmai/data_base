# This workflow runs when there is a pull request on QA branch.
# Terraform plan will be executed in the QA Terraform Cloud workspace.

name: infra-qa-speculative-build-workflow

on:
  workflow_dispatch:

  pull_request:
    branches:
      - QA
    paths:
      - "infrastructure/**"
      - ".github/workflows/build_qa_infra_plan_workflow.yaml"
      - ".github/workflows/deploy_qa_infra_apply_workflow.yaml"

jobs:
  Infra-QA-Speculative-Build:
    if: github.event.pull_request.merged != true
    environment: QA
    name: QA Terraform Plan Infra Workflow
    runs-on: humana-internal-cld3

    env:
      GH_TOKEN: ${{ github.token }}
      SPN_CLIENT_ID: ${{ secrets.SPN_CLIENT_ID }}
      SPN_CLIENT_SECRET: ${{ secrets.SPN_CLIENT_SECRET }}
      SPN_TENANT_ID: ${{ secrets.SPN_TENANT_ID }}
      TF_WORKSPACE_NAME: ${{ vars.TF_WORKSPACE_NAME }}
      ENV: ${{ vars.ENV }}

    steps:
      - uses: actions/checkout@v2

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
        env:
          TF_VAR_env: ${{ vars.ENV }}
        run: |
          cat > config.remote.tfbackend <<EOT
          # config.remote.tfbackend
          workspaces { name = "$TF_WORKSPACE_NAME" }
          hostname = "app.terraform.io"
          organization = "humanaprd"
          EOT

      - name: TF Init&Plan
        working-directory: "./infrastructure"
        env:
          TF_VAR_env: ${{ vars.ENV }}
        run: |
          cat config.remote.tfbackend
          terraform init -backend-config=config.remote.tfbackend
          terraform plan