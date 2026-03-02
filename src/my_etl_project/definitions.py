# from pathlib import Path

# from dagster import definitions, load_from_defs_folder


# @definitions
# def defs():
#     return load_from_defs_folder(path_within_project=Path(__file__).parent)


# src/my_etl_project/definitions.py
# from dagster import Definitions, load_assets_from_current_module, load_assets_from_modules
# from my_etl_project.resources import pyspark_resource, s3_client_resource
# from my_etl_project.assets import ingestion, processing
# import os
# from dotenv import load_dotenv

# load_dotenv()

# print("AWS_ACCESS_KEY_ID:", os.getenv("AWS_ACCESS_KEY_ID"))
# print("AWS_SECRET_ACCESS_KEY:", os.getenv("AWS_SECRET_ACCESS_KEY"))

# all_assets = (
#     load_assets_from_modules([ingestion, processing])
# )

# defs = Definitions(
#     assets=all_assets,
#     resources={
#         "pyspark": pyspark_resource,
#         "s3_client": s3_client_resource,
#     }
# )

# src/my_etl_project/definitions.py

# dagster dev -f definitions.py         # To run in development mode (local Spark) in the foloder containing definitions.py

# import os
# import sys
# import boto3
# from dotenv import load_dotenv
# import subprocess

# from dagster import AssetExecutionContext, AssetIn, Nothing, Definitions, EnvVar, open_pipes_session, PipesEnvContextInjector, AssetCheckSpec, asset
# # from dagster_pipes import DefaultPipesContextInjector
# from dagster_aws.pipes import PipesEMRClient, PipesS3MessageReader

# load_dotenv()

# DAGSTER_PIPES_BUCKET=os.getenv("DAGSTER_PIPES_BUCKET", "ftf-etl-dagster-pipes-messages")   
# AWS_DEFAULT_REGION=os.getenv("AWS_DEFAULT_REGION", "ap-south-1")
# IS_LOCAL = os.getenv("LOCAL_DEV", "false").lower() == "true"
# print(f"DAGSTER_PIPES_BUCKET: {os.getenv('DAGSTER_PIPES_BUCKET')}")

# @asset(
#     description="Launches EMR job to download and process PUF JSON files from index URLs"
# )
################################################# TEST RUN ################################################################
# @asset(
#     group_name="Marketplace_Data", # Product-friendly grouping
#     check_specs=[
#         AssetCheckSpec(
#             name="ingestion_quality_check", 
#             asset="ftf_exchange_data_download",
#             description="Verifies that 100% of JSON URLs were successfully downloaded."
#         )
#     ]
# )
# def ftf_exchange_data_download(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
#     if not IS_LOCAL:
#         # ── Customize these values ──────────────────────────────────────────────
#         SCRIPT_S3_PATH = "s3://ftf-etl/scripts/4_download_json_dag_pipe.py"  # where you uploaded the script
#         BUCKET = "ftf-etl"
#         VENV_PEX_PATH = None  # set to "s3://your-bucket/venv.pex" if using PEX

#         # Optional: pass arguments to your script
#         script_args = ["--s3-bucket", BUCKET]

#         # EMR cluster configuration (transient cluster example – adjust to your needs)
#         result = pipes_emr_client.run(
#             context=context,
#             run_job_flow_params={
#                 "Name": "Dagster-PUF-JSON-Downloader",
#                 "ReleaseLabel": "emr-7.12.0",  # or emr-7.x for newer Spark
#                 "Applications": [{"Name": "Spark"}],
#                 "BootstrapActions": [
#                     {
#                         "Name": "Install Dagster Pipes",
#                         "ScriptBootstrapAction": {
#                             "Path": "s3://ftf-etl/scripts/bootstrap.sh" # Path to your shell script
#                         }
#                     }
#                 ],
#                 "Instances": {
#                     "InstanceGroups": [
#                         {
#                             "Name": "Master",
#                             "InstanceRole": "MASTER",
#                             "InstanceType": "m5.xlarge",
#                             "InstanceCount": 1,
#                         },
#                         {
#                             "Name": "Core",
#                             "InstanceRole": "CORE",
#                             "InstanceType": "m5.xlarge",
#                             "InstanceCount": 2,  # scale as needed
#                         },
#                     ],
#                     "KeepJobFlowAliveWhenNoSteps": False,  # auto-terminate after job
#                     "TerminationProtected": False,
#                 },
#                 "VisibleToAllUsers": True,
#                 "JobFlowRole": "EMR_EC2_DefaultRole",      # ← make sure this role exists
#                 "ServiceRole": "EMR_DefaultRole",          # ← make sure this role exists
#             },
#             steps=[
#                 {
#                     "Name": "Download & Process PUF JSONs",
#                     "ActionOnFailure": "TERMINATE_CLUSTER",
#                     "HadoopJarStep": {
#                         "Jar": "command-runner.jar",
#                         "Args": [
#                             "spark-submit",
#                             "--deploy-mode", "cluster",
#                             "--master", "yarn",
#                             # If using PEX for dependencies:
#                             # "--files", VENV_PEX_PATH,
#                             # "--conf", "spark.pyspark.python=./venv.pex",
#                             SCRIPT_S3_PATH,
#                             *script_args,
#                         ],
#                     },
#                 }
#             ],
#             # Forward EMR step logs (stdout/stderr) to Dagster UI
#             forward_logs=True,
#         )

#         return result.get_materialize_result()
#     # LOCAL: Use a local pipes session
#     SCRIPT_LOCAL_PATH = "/Users/apple/Documents/PySpark/4_download_json_dag_pipe.py"  # Local path to your script
#     message_reader = PipesS3MessageReader(
#         bucket=os.getenv("DAGSTER_PIPES_BUCKET"),
#         client=boto3.client("s3")
#     )
    
#     # Context injector tells the script where to find the Dagster metadata
#     context_injector = PipesEnvContextInjector()

#     with open_pipes_session(
#         context=context,
#         message_reader=message_reader,
#         context_injector=context_injector
#     ) as session:
        
#         # This creates the environment variables/CLI args the script needs
#         pipes_env_vars = session.get_bootstrap_env_vars()
#         pipes_env_vars["PIPES_LOCAL_MODE"] = "true"
        
#         cmd = [
#             "spark-submit",
#             "--master", "local[*]",
#             "--conf", f"spark.pyspark.python={sys.executable}",
#             SCRIPT_LOCAL_PATH,
#             "--s3-bucket", "ftf-etl"
#         ]
        
#         # # Run the process and pass the pipes environment variables
#         # result = subprocess.run(
#         #     cmd,
#         #     check=True,
#         #     capture_output=True,   # helpful for debugging
#         #     text=True
#         # )
#         # print("STDOUT:", result.stdout)   # for local visibility
#         # print("STDERR:", result.stderr)
#         # return session.get_results()
#         try:
#             subprocess.run(
#                 cmd,
#                 env={**os.environ, **pipes_env_vars},  # Pass pipes env vars to the script
#                 check=True,
#                 capture_output=True,
#                 text=True
#             )
#             print("Spark job started!")

#         except subprocess.CalledProcessError as e:
#             print("Spark job failed!")
#             print("Return code:", e.returncode)
#             print("STDOUT:\n", e.stdout)
#             print("STDERR:\n", e.stderr)
#             raise
#     yield from session.get_results()

# # defs = Definitions(
# #     assets=[ftf_exchange_data_download],
# #     resources={
# #         "pipes_emr_client": PipesEMRClient(
# #             message_reader=PipesS3MessageReader(
# #                 client=boto3.client("s3"),
# #                 region="ap-south-1",
# #                 # Use an existing S3 bucket for Pipes messages (create if needed)
# #                 bucket=EnvVar("DAGSTER_PIPES_BUCKET"),  # e.g. "ftf-etl-pipes-messages"
# #             )
# #         )
# #     },
# # )

# defs = Definitions(
#     assets=[ftf_exchange_data_download],
#     resources={
#         "pipes_emr_client": PipesEMRClient(
#             # region_name="ap-south-1",
#             message_reader=PipesS3MessageReader(
#                 client=boto3.client("s3",
#                 region_name="ap-south-1"
#                 ),
#                 bucket=EnvVar("DAGSTER_PIPES_BUCKET"),
#             )
#         )
#     },
# )

##########################################################################################################################


# BUCKET = "ftf-etl"
# EMR_PARAMS = {
#     "ReleaseLabel": "emr-7.12.0",
#     "Applications": [{"Name": "Spark"}],
#     "BootstrapActions": [
#         {
#             "Name": "Install Dagster Pipes",
#             "ScriptBootstrapAction": {
#                 "Path": f"s3://{BUCKET}/scripts/bootstrap.sh"
#             }
#         }
#     ],
#     "Instances": {
#         "InstanceGroups": [
#             {"Name": "Master", "InstanceRole": "MASTER", "InstanceType": "m5.xlarge", "InstanceCount": 1},
#             {"Name": "Core", "InstanceRole": "CORE", "InstanceType": "m5.xlarge", "InstanceCount": 2},
#         ],
#         "KeepJobFlowAliveWhenNoSteps": False,
#         "TerminationProtected": False,
#     },
#     "JobFlowRole": "EMR_EC2_DefaultRole",
#     "ServiceRole": "EMR_DefaultRole",
# }

# # --- Shared Hadoop/Spark Packages and Config ---
# COMMON_PACKAGES = "com.microsoft.sqlserver:mssql-jdbc:12.6.1.jre8" 
# # ",org.apache.hadoop:hadoop-aws:3.4.0,com.amazonaws:aws-java-sdk-bundle:1.12.262"
# # S3_CONF = [
# #     "--conf", "spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
# #     "--conf", "spark.hadoop.fs.s3a.endpoint=s3.us-east-1.amazonaws.com"
# # ]
# S3A_CONF = [
#     "--conf", "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
#     "--conf", "spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.InstanceProfileCredentialsProvider",
#     "--conf", "spark.hadoop.fs.s3a.endpoint=s3.ap-south-1.amazonaws.com", 
# ]

# # S3A_CONF = [
# #     "--conf", "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
# #     # Update to the IAMInstanceCredentialsProvider
# #     "--conf", "spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.auth.IAMInstanceCredentialsProvider",
# #     "--conf", "spark.hadoop.fs.s3a.endpoint=s3.ap-south-1.amazonaws.com",
# # ]

# # --- Step 1: Exchange Plans Data ---
# @asset(group_name="Marketplace_ETL")
# def step_1_plans(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
#     return pipes_emr_client.run(
#         context=context,
#         run_job_flow_params={
#         **EMR_PARAMS, 
#         "Name": "Step-1-Exchange-Plans",
#         "LogUri": "s3://ftf-emr-logs/",
#         "Steps": [{
#             "Name": "111_changed_ex_plans_data",
#             "HadoopJarStep": {
#                 "Jar": "command-runner.jar",
#                 "Args": [
#                     "spark-submit", "--deploy-mode", "cluster",
#                     "--master", "yarn", "--driver-memory", "8g", "--packages", COMMON_PACKAGES, *S3A_CONF,
#                     f"s3://{BUCKET}/scripts/111_changed_ex_plans_data.py",
#                     "--run-mode", "cloud",
#                     "--s3-bucket", f"s3a://{BUCKET}/test/FED/Plans/FED/",
#                     "--plans-output-path", f"s3a://{BUCKET}/test/FED/Plans/FED/_processed/plans_csv/",
#                     "--plans-output-num-files", "8",
#                     "--load-plan-puf",
#                     "--plan-puf-s3-path", f"s3a://{BUCKET}/exchange_drugs/Plan-PUF/FED/",
#                     "--plan-puf-output-path", f"s3a://{BUCKET}/test/FED/Plans/FED/_processed/plan_puf_csv/",
#                     "--plan-puf-output-num-files", "8",
#                     "--truncate"
#                 ]
#             }
#         }]}
#     ).get_materialize_result()

# # --- Step 2: Exchange Formulary Data ---
# @asset(group_name="Marketplace_ETL", ins={"upstream": AssetIn("step_1_plans", dagster_type=Nothing)})
# def step_2_formulary(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
#     return pipes_emr_client.run(
#         context=context,
#         run_job_flow_params={**EMR_PARAMS, "Name": "Step-2-Exchange-Formulary", "LogUri": "s3://ftf-emr-logs/",
#         "Steps": [{
#             "Name": "112_changed_ex_formulary_data",
#             "HadoopJarStep": {
#                 "Jar": "command-runner.jar",
#                 "Args": [
#                     "spark-submit", "--deploy-mode", "cluster",
#                     "--master", "yarn", "--driver-memory", "8g", "--packages", COMMON_PACKAGES, *S3A_CONF,
#                     f"s3://{BUCKET}/scripts/112_changed_ex_formulary_data.py",
#                     "--run-mode", "cloud",
#                     "--s3-bucket", f"s3a://{BUCKET}/test/FED/Formulary/FED/",
#                     "--formulary-output-base", f"s3a://{BUCKET}/test/FED/Formulary/FED/_processed/formulary_csv/",
#                     "--formulary-output-num-files", "8",
#                     "--truncate"
#                 ]
#             }
#         }]}
#     ).get_materialize_result()

# # --- Step 3: Exchange Drug Pipeline ---
# @asset(group_name="Marketplace_ETL", ins={"upstream": AssetIn("step_2_formulary", dagster_type=Nothing)})
# def step_3_drug_pipeline(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
#     return pipes_emr_client.run(
#         context=context,
#         run_job_flow_params={**EMR_PARAMS, "Name": "Step-3-Drug-Pipeline", "LogUri": "s3://ftf-emr-logs/",
#         "Steps" : [{
#             "Name": "113_changed_ex_drug_pipeline",
#             "HadoopJarStep": {
#                 "Jar": "command-runner.jar",
#                 "Args": [
#                     "spark-submit", "--deploy-mode", "cluster",
#                     "--master", "yarn", "--driver-memory", "8g", "--packages", COMMON_PACKAGES, *S3A_CONF,
#                     f"s3://{BUCKET}/scripts/113_changed_ex_drug_pipeline.py",
#                     "--mssql-url", "jdbc:sqlserver://ftf-etl.cqbsuycq2vnd.us-east-1.rds.amazonaws.com:1433;databaseName=ftf_etl_opt;encrypt=true;trustServerCertificate=true",
#                     "--mssql-user", "AdraFTF", "--mssql-password", "######", "--mssql-database", "ftf_etl_opt",
#                     "--year", "2026",
#                     "--plans-csv-path", f"s3a://{BUCKET}/test/FED/Plans/FED/_processed/plans_csv/",
#                     "--formulary-csv-base", f"s3a://{BUCKET}/test/FED/Formulary/FED/_processed/formulary_csv/",
#                     "--plan-puf-csv-path", f"s3a://{BUCKET}/test/FED/Plans/FED/_processed/plan_puf_csv/",
#                     "--out-csv-path", f"s3a://{BUCKET}/test/FED/ExchangeDrugs/_processed/exchange_drugs_csv/",
#                     "--out-csv-num-files", "1",
#                     "--plan-drug-tiers-csv-path", f"s3://{BUCKET}/helpers/plan_drug_tiers.csv",
#                     "--skip-mssql"
#                 ]
#             }
#         }]}
#     ).get_materialize_result()

# # --- Step 4: Exchange Formulary Pipeline ---
# @asset(group_name="Marketplace_ETL", ins={"upstream": AssetIn("step_3_drug_pipeline", dagster_type=Nothing)})
# def step_4_formulary_pipeline(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
#     return pipes_emr_client.run(
#         context=context,
#         run_job_flow_params={**EMR_PARAMS, "Name": "Step-4-Formulary-Pipeline", "LogUri": "s3://ftf-emr-logs/",
#         "Steps": [{
#             "Name": "114_changed_ex_formulary_pipeline",
#             "HadoopJarStep": {
#                 "Jar": "command-runner.jar",
#                 "Args": [
#                     "spark-submit", "--deploy-mode", "cluster",
#                     "--master", "yarn", "--driver-memory", "8g", "--packages", COMMON_PACKAGES, *S3A_CONF,
#                     f"s3://{BUCKET}/scripts/114_changed_ex_formulary_pipeline.py",
#                     "--year", "2026",
#                     "--plan-puf-csv-path", f"s3a://{BUCKET}/test/FED/Plans/FED/_processed/plan_puf_csv/",
#                     "--formulary-csv-base", f"s3a://{BUCKET}/test/FED/Formulary/FED/_processed/formulary_csv/",
#                     "--insurances-csv-path", f"s3a://{BUCKET}/helpers/insurances.csv",
#                     "--states-csv-path", f"s3a://{BUCKET}/helpers/states.csv",
#                     "--output-s3-path", f"s3a://{BUCKET}/test/FED/Formulary/FED/_processed/formulary_output/"
#                 ]
#             }
#         }]}
#     ).get_materialize_result()

# # --- Step 5: Final Drug Index Pipeline ---
# @asset(group_name="Marketplace_ETL", ins={"upstream": AssetIn("step_4_formulary_pipeline", dagster_type=Nothing)})
# def step_5_drug_index(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
#     return pipes_emr_client.run(
#         context=context,
#         run_job_flow_params={**EMR_PARAMS, "Name": "Step-5-Drug-Index", "LogUri": "s3://ftf-emr-logs/",
#         "Steps" : [{
#             "Name": "115_changed_formulary_drug_index",
#             "HadoopJarStep": {
#                 "Jar": "command-runner.jar",
#                 "Args": [
#                     "spark-submit", "--deploy-mode", "cluster",
#                     "--master", "yarn", "--driver-memory", "8g", "--packages", COMMON_PACKAGES, *S3A_CONF,
#                     f"s3://{BUCKET}/scripts/115_changed_formulary_drug_index.py",
#                     "--ga-exchange-drugs-csv-path", f"s3a://{BUCKET}/exchange_drugs/_processed/exchange_drugs_csv/ga/",
#                     "--fed-exchange-drugs-csv-path", f"s3a://{BUCKET}/exchange_drugs/_processed/exchange_drugs_csv/fed/",
#                     "--ga-formularies-csv-path", f"s3a://{BUCKET}/exchange_drugs/_processed/formulary_csv/ga/",
#                     "--fed-formularies-csv-path", f"s3a://{BUCKET}/exchange_drugs/_processed/formulary_csv/fed/",
#                     "--rxnormga-csv-path", f"s3a://{BUCKET}/helpers/rxnorm.csv",
#                     "--medical-conditions-csv-path", f"s3a://{BUCKET}/helpers/medicalconditions.csv",
#                     "--states-csv-path", f"s3a://{BUCKET}/helpers/states.csv",
#                     "--cmsdrugs-csv-path", f"s3a://{BUCKET}/cmsdrugs/cmsdrugs.csv",
#                     "--drugs-csv-path", f"s3a://{BUCKET}/drugs/drugs.csv",
#                     "--out-csv-path", f"s3a://{BUCKET}/formulary_drug_index_all",
#                     "--out-csv-num-files", "4"
#                 ]
#             }
#         }]}
#     ).get_materialize_result()

# # --- Resource and Definition Setup ---
# defs = Definitions(
#     assets=[step_1_plans, step_2_formulary, step_3_drug_pipeline, step_4_formulary_pipeline, step_5_drug_index],
#     resources={
#         "pipes_emr_client": PipesEMRClient(
#             message_reader=PipesS3MessageReader(
#                 client=boto3.client("s3", region_name="ap-south-1"),
#                 bucket=os.getenv("DAGSTER_PIPES_BUCKET"),
#             )
#         )
#     },
# )


################################# FOR LOCAL AND EMR VERSION MARCH 2 WORKING VERSION ###########################################################

# import os
# import sys
# import boto3
# import subprocess
# from dotenv import load_dotenv

# from dagster import (
#     AssetExecutionContext, 
#     AssetIn, 
#     Nothing, 
#     Definitions, 
#     EnvVar, 
#     PipesEnvContextInjector, 
#     AssetCheckSpec,
#     open_pipes_session, 
#     asset
# )
# from dagster_aws.pipes import PipesEMRClient, PipesS3MessageReader

# load_dotenv()

# # --- Configurations ---
# BUCKET = "ftf-etl-test"
# EMR_PARAMS = {
#     "ReleaseLabel": "emr-7.12.0",
#     "Applications": [{"Name": "Spark"}],
#     "BootstrapActions": [
#         {
#             "Name": "Install Dagster Pipes",
#             "ScriptBootstrapAction": {
#                 "Path": f"s3://{BUCKET}/scripts/bootstrap.sh"
#             }
#         }
#     ],
#     "Instances": {
#         "InstanceGroups": [
#             {"Name": "Master", "InstanceRole": "MASTER", "InstanceType": "m5.xlarge", "InstanceCount": 1},
#             {"Name": "Core", "InstanceRole": "CORE", "InstanceType": "m5.xlarge", "InstanceCount": 2},
#         ],
#         "KeepJobFlowAliveWhenNoSteps": False,
#         "TerminationProtected": False,
#     },
#     "JobFlowRole": "EMR_EC2_DefaultRole",
#     "ServiceRole": "EMR_DefaultRole",
# }
# IS_LOCAL = os.getenv("LOCAL_DEV", "false").lower() == "true"
# LOCAL_SCRIPT_BASE = "/Users/apple/Documents/PySpark" # Update this to your folder

# # COMMON_PACKAGES = "com.microsoft.sqlserver:mssql-jdbc:12.6.1.jre8" 
# S3A_CONF = [
#     "--conf", "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
#     "--conf", "spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.InstanceProfileCredentialsProvider",
#     "--conf", "spark.hadoop.fs.s3a.endpoint=s3.ap-south-1.amazonaws.com", 
# ]
# COMMON_PACKAGES = (
#     "com.microsoft.sqlserver:mssql-jdbc:12.6.1.jre8,"
#     "org.apache.hadoop:hadoop-aws:3.4.0,"  # Use 3.3.4 if using Spark 3.x for better stability
#     "com.amazonaws:aws-java-sdk-bundle:1.12.262"
# )
# # --packages com.microsoft.sqlserver:mssql-jdbc:12.6.1.jre8,org.apache.hadoop:hadoop-aws:3.4.0,com.amazonaws:aws-java-sdk-bundle:1.12.262   
# # --conf spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.EnvironmentVariableCredentialsProvider   
# # --conf spark.hadoop.fs.s3a.endpoint=s3.us-east-1.amazonaws.com
# # Helper function to run Spark locally using Pipes
# def run_local_spark(context, script_path, args):
#     message_reader = PipesS3MessageReader(
#         bucket=os.getenv("DAGSTER_PIPES_BUCKET"),
#         client=boto3.client("s3")
#     )
#     with open_pipes_session(
#         context=context,
#         message_reader=message_reader,
#         context_injector=PipesEnvContextInjector()
#     ) as session:
#         pipes_env_vars = session.get_bootstrap_env_vars()
        
#         cmd = [
#             "spark-submit",
#             "--master", "local[*]",
#             "--packages", COMMON_PACKAGES,
#             "--conf", "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
#             "--conf", "spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
#             "--conf", "spark.hadoop.fs.s3a.endpoint=s3.ap-south-1.amazonaws.com", # Use your region
#             "--conf", f"spark.pyspark.python={sys.executable}",
#             script_path,
#             *args
#         ]
        
#         subprocess.run(
#             cmd,
#             env={**os.environ, **pipes_env_vars},
#             check=True
#         )
#     yield from session.get_results()


# @asset(group_name="Marketplace_ETL")
# def step_1_CMS_Download(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
#     script_name = "111_changed_cms_download_pipeline.py"
#     args = [
#         "--url", "https://data.cms.gov/sites/default/files/dataset_zips/05bbc54e01f4d99b7666a047db193da8/Monthly Prescription Drug Plan Formulary and Pharmacy Network Information.zip",
#         "--s3_stage_dir", "s3a://ftf-etl/cms/input/2025-12/",
#         "--base_names", "basic drugs formulary file,plan information,geographic locator file",
#         "--detect_zip_by_magic",
#         "--local_work_dir", "/tmp/cms_etl_work",
#     ]
    
#     if IS_LOCAL:
#         return run_local_spark(context, f"{LOCAL_SCRIPT_BASE}/{script_name}", args)

#     return pipes_emr_client.run(
#         context=context,
#         run_job_flow_params={
#             **EMR_PARAMS, 
#             "Name": "Step-1-CMS-Download",
#             "Steps": [{
#                 "Name": script_name,
#                 "HadoopJarStep": {
#                     "Jar": "command-runner.jar",
#                     "Args": ["spark-submit", "--deploy-mode", "cluster", "--master", "yarn", "--packages", COMMON_PACKAGES, *S3A_CONF, f"s3://{BUCKET}/scripts/{script_name}", *args]
#                 }
#             }]
#         }
#     ).get_materialize_result()

# @asset(group_name="Marketplace_ETL", ins={"upstream": AssetIn("step_1_CMS_Download", dagster_type=Nothing)})
# def step_2_CMS_ETL_Pipeline(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
#     script_name = "112_changed_cms_etl_pipeline.py"
#     args = [
#         "--input-mode", "s3",
#         "--source-folder", "s3a://ftf-etl/cms/input/2025-12/",
#         "--formulary-year", "2026",
#         "--insurance-id", "1",
#         "--created-by", "1",
#         "--s3-output-base", "s3a://ftf-etl/cms",
#         "--s3-output-mode", "overwrite",
#         "--states-csv", "s3a://ftf-etl/helpers/states.csv"
#     ]
    
#     if IS_LOCAL:
#         return run_local_spark(context, f"{LOCAL_SCRIPT_BASE}/{script_name}", args)

#     return pipes_emr_client.run(
#         context=context,
#         run_job_flow_params={
#             **EMR_PARAMS, 
#             "Name": "Step-2-CMS-ETL-Pipeline",
#             "Steps": [{
#                 "Name": script_name,
#                 "HadoopJarStep": {
#                     "Jar": "command-runner.jar",
#                     "Args": ["spark-submit", "--deploy-mode", "cluster", "--master", "yarn", "--packages", COMMON_PACKAGES, *S3A_CONF, f"s3://{BUCKET}/scripts/{script_name}", *args]
#                 }
#             }]
#         }
#     ).get_materialize_result()

# @asset(group_name="Marketplace_ETL",ins={"upstream": AssetIn("step_2_CMS_ETL_Pipeline", dagster_type=Nothing)})
# def step_3_FED_plans(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
#     script_name = "113_changed_ex_plans_data.py"
#     args = [
#         "--run-mode", "cloud",
#         "--s3-bucket", f"s3a://{BUCKET}/exchange_drugs/Plans/FED/",
#         "--plans-output-path", f"s3a://{BUCKET}/exchange_drugs/Plans/FED/_processed/plans_csv/",
#         "--plans-output-num-files", "8",
#         "--load-plan-puf",
#         "--plan-puf-s3-path", f"s3a://{BUCKET}/exchange_drugs/Plan-PUF/FED/",
#         "--plan-puf-output-path", f"s3a://{BUCKET}/exchange_drugs/Plans/FED/_processed/plan_puf_csv/",
#         "--plan-puf-output-num-files", "8",
#         "--truncate"
#     ]
    
#     if IS_LOCAL:
#         return run_local_spark(context, f"{LOCAL_SCRIPT_BASE}/{script_name}", args)

#     return pipes_emr_client.run(
#         context=context,
#         run_job_flow_params={
#             **EMR_PARAMS, 
#             "Name": "Step-3-Exchange-Plans-FED",
#             "Steps": [{
#                 "Name": script_name,
#                 "HadoopJarStep": {
#                     "Jar": "command-runner.jar",
#                     "Args": ["spark-submit", "--deploy-mode", "cluster", "--master", "yarn", "--packages", COMMON_PACKAGES, *S3A_CONF, f"s3://{BUCKET}/scripts/{script_name}", *args]
#                 }
#             }]
#         }
#     ).get_materialize_result()

# @asset(group_name="Marketplace_ETL",ins={"upstream": AssetIn("step_3_FED_plans", dagster_type=Nothing)})
# def step_4_GA_plans(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
#     script_name = "113_changed_ex_plans_data.py"
#     args = [
#         "--run-mode", "cloud",
#         "--s3-bucket", f"s3a://{BUCKET}/exchange_drugs/Plans/GA/",
#         "--plans-output-path", f"s3a://{BUCKET}/exchange_drugs/Plans/GA/_processed/plans_csv/",
#         "--plans-output-num-files", "8",
#         "--load-plan-puf",
#         "--plan-puf-s3-path", f"s3a://{BUCKET}/exchange_drugs/Plan-PUF/GA/",
#         "--plan-puf-output-path", f"s3a://{BUCKET}/exchange_drugs/Plans/GA/_processed/plan_puf_csv/",
#         "--plan-puf-output-num-files", "8",
#         "--truncate"
#     ]
    
#     if IS_LOCAL:
#         return run_local_spark(context, f"{LOCAL_SCRIPT_BASE}/{script_name}", args)

#     return pipes_emr_client.run(
#         context=context,
#         run_job_flow_params={
#             **EMR_PARAMS, 
#             "Name": "Step-4-Exchange-Plans-GA",
#             "Steps": [{
#                 "Name": script_name,
#                 "HadoopJarStep": {
#                     "Jar": "command-runner.jar",
#                     "Args": ["spark-submit", "--deploy-mode", "cluster", "--master", "yarn", "--packages", COMMON_PACKAGES, *S3A_CONF, f"s3://{BUCKET}/scripts/{script_name}", *args]
#                 }
#             }]
#         }
#     ).get_materialize_result()

# # --- Step 3: Exchange Formulary Data ---
# @asset(group_name="Marketplace_ETL", ins={"upstream": AssetIn("step_4_GA_plans", dagster_type=Nothing)})
# def step_5_FED_formulary(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
#     script_name = "114_changed_ex_formulary_data.py"
#     args = [
#         "--run-mode", "cloud",
#         "--s3-bucket", f"s3a://{BUCKET}/exchange_drugs/Formulary/FED/",
#         "--formulary-output-base", f"s3a://{BUCKET}/exchange_drugs/Formulary/FED/_processed/formulary_csv/",
#         "--formulary-output-num-files", "8",
#         "--truncate"
#     ]

#     if IS_LOCAL:
#         return run_local_spark(context, f"{LOCAL_SCRIPT_BASE}/{script_name}", args)

#     return pipes_emr_client.run(
#         context=context,
#         run_job_flow_params={
#             **EMR_PARAMS, 
#             "Name": "Step-5-Exchange-Formulary-FED",
#             "Steps": [{
#                 "Name": script_name,
#                 "HadoopJarStep": {
#                     "Jar": "command-runner.jar",
#                     "Args": ["spark-submit", "--deploy-mode", "cluster", "--master", "yarn", "--packages", COMMON_PACKAGES, *S3A_CONF, f"s3://{BUCKET}/scripts/{script_name}", *args]
#                 }
#             }]
#         }
#     ).get_materialize_result()

# @asset(group_name="Marketplace_ETL", ins={"upstream": AssetIn("step_5_FED_formulary", dagster_type=Nothing)})
# def step_6_GA_formulary(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
#     script_name = "114_changed_ex_formulary_data.py"
#     args = [
#         "--run-mode", "cloud",
#         "--s3-bucket", f"s3a://{BUCKET}/exchange_drugs/Formulary/GA/",
#         "--formulary-output-base", f"s3a://{BUCKET}/exchange_drugs/Formulary/GA/_processed/formulary_csv/",
#         "--formulary-output-num-files", "8",
#         "--truncate"
#     ]

#     if IS_LOCAL:
#         return run_local_spark(context, f"{LOCAL_SCRIPT_BASE}/{script_name}", args)

#     return pipes_emr_client.run(
#         context=context,
#         run_job_flow_params={
#             **EMR_PARAMS, 
#             "Name": "Step-6-Exchange-Formulary-GA",
#             "Steps": [{
#                 "Name": script_name,
#                 "HadoopJarStep": {
#                     "Jar": "command-runner.jar",
#                     "Args": ["spark-submit", "--deploy-mode", "cluster", "--master", "yarn", "--packages", COMMON_PACKAGES, *S3A_CONF, f"s3://{BUCKET}/scripts/{script_name}", *args]
#                 }
#             }]
#         }
#     ).get_materialize_result()

# # --- Step 5: Exchange Drug Pipeline ---
# @asset(group_name="Marketplace_ETL", ins={"upstream": AssetIn("step_6_GA_formulary", dagster_type=Nothing)})
# def step_7_FED_drug_pipeline(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
#     script_name = "115_changed_ex_drug_pipeline.py"
#     args = [
#         "--mssql-url", "jdbc:sqlserver://ftf-etl.cqbsuycq2vnd.us-east-1.rds.amazonaws.com:1433;databaseName=ftf_etl_opt;encrypt=true;trustServerCertificate=true",
#         "--mssql-user", "AdraFTF", "--mssql-password", "AdraFTF123!", "--mssql-database", "ftf_etl_opt",
#         "--year", "2026",
#         "--plans-csv-path", f"s3a://{BUCKET}/exchange_drugs/Plans/FED/_processed/plans_csv/",
#         "--formulary-csv-base", f"s3a://{BUCKET}/exchange_drugs/Formulary/FED/_processed/formulary_csv/",
#         "--plan-puf-csv-path", f"s3a://{BUCKET}/exchange_drugs/Plans/FED/_processed/plan_puf_csv/",
#         "--out-csv-path", f"s3a://{BUCKET}/exchange_drugs/_processed/exchange_drugs_csv/FED/",
#         "--out-csv-num-files", "1",
#         "--plan-drug-tiers-csv-path", f"s3://{BUCKET}/helpers/plan_drug_tiers.csv",
#         "--skip-mssql"
#     ]

#     if IS_LOCAL:
#         return run_local_spark(context, f"{LOCAL_SCRIPT_BASE}/{script_name}", args)

#     return pipes_emr_client.run(
#         context=context,
#         run_job_flow_params={
#             **EMR_PARAMS, 
#             "Name": "Step-7-FED-Drug-Pipeline",
#             "LogUri": "s3://ftf-emr-logs/",
#             "Steps": [{
#                 "Name": script_name,
#                 "HadoopJarStep": {
#                     "Jar": "command-runner.jar",
#                     "Args": ["spark-submit", "--deploy-mode", "cluster", "--master", "yarn", "--packages", COMMON_PACKAGES, *S3A_CONF, f"s3://{BUCKET}/scripts/{script_name}", *args]
#                 }
#             }]
#         }
#     ).get_materialize_result()

# @asset(group_name="Marketplace_ETL", ins={"upstream": AssetIn("step_7_FED_drug_pipeline", dagster_type=Nothing)})
# def step_8_GA_drug_pipeline(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
#     script_name = "115_changed_ex_drug_pipeline.py"
#     args = [
#         "--mssql-url", "jdbc:sqlserver://ftf-etl.cqbsuycq2vnd.us-east-1.rds.amazonaws.com:1433;databaseName=ftf_etl_opt;encrypt=true;trustServerCertificate=true",
#         "--mssql-user", "AdraFTF", "--mssql-password", "AdraFTF123!", "--mssql-database", "ftf_etl_opt",
#         "--year", "2026",
#         "--plans-csv-path", f"s3a://{BUCKET}/exchange_drugs/Plans/GA/_processed/plans_csv/",
#         "--formulary-csv-base", f"s3a://{BUCKET}/exchange_drugs/Formulary/GA/_processed/formulary_csv/",
#         "--plan-puf-csv-path", f"s3a://{BUCKET}/exchange_drugs/Plans/GA/_processed/plan_puf_csv/",
#         "--out-csv-path", f"s3a://{BUCKET}/exchange_drugs/_processed/exchange_drugs_csv/GA/",
#         "--out-csv-num-files", "1",
#         "--plan-drug-tiers-csv-path", f"s3://{BUCKET}/helpers/plan_drug_tiers.csv",
#         "--skip-mssql"
#     ]

#     if IS_LOCAL:
#         return run_local_spark(context, f"{LOCAL_SCRIPT_BASE}/{script_name}", args)

#     return pipes_emr_client.run(
#         context=context,
#         run_job_flow_params={
#             **EMR_PARAMS, 
#             "Name": "Step-8-GA-Drug-Pipeline",
#             "LogUri": "s3://ftf-emr-logs/",
#             "Steps": [{
#                 "Name": script_name,
#                 "HadoopJarStep": {
#                     "Jar": "command-runner.jar",
#                     "Args": ["spark-submit", "--deploy-mode", "cluster", "--master", "yarn", "--packages", COMMON_PACKAGES, *S3A_CONF, f"s3://{BUCKET}/scripts/{script_name}", *args]
#                 }
#             }]
#         }
#     ).get_materialize_result()

# # --- Step 6: Exchange Formulary Pipeline ---
# @asset(group_name="Marketplace_ETL", ins={"upstream": AssetIn("step_8_GA_drug_pipeline", dagster_type=Nothing)})
# def step_9_FED_formulary_pipeline(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
#     script_name = "116_changed_ex_formulary_pipeline.py"
#     args = [
#         "--year", "2026",
#         "--plan-puf-csv-path", f"s3a://{BUCKET}/exchange_drugs/Plans/FED/_processed/plan_puf_csv/",
#         "--formulary-csv-base", f"s3a://{BUCKET}/exchange_drugs/Formulary/FED/_processed/formulary_csv/",
#         "--insurances-csv-path", f"s3a://{BUCKET}/helpers/insurances.csv",
#         "--states-csv-path", f"s3a://{BUCKET}/helpers/states.csv",
#         "--output-s3-path", f"s3a://{BUCKET}/exchange_drugs/_processed/formulary_output/FED/"
#     ]

#     if IS_LOCAL:
#         return run_local_spark(context, f"{LOCAL_SCRIPT_BASE}/{script_name}", args)

#     return pipes_emr_client.run(
#         context=context,
#         run_job_flow_params={
#             **EMR_PARAMS, 
#             "Name": "Step-9-FED-Formulary-Pipeline", 
#             "LogUri": "s3://ftf-emr-logs/",
#             "Steps": [{
#                 "Name": script_name,
#                 "HadoopJarStep": {
#                     "Jar": "command-runner.jar",
#                     "Args": ["spark-submit", "--deploy-mode", "cluster", "--master", "yarn", "--packages", COMMON_PACKAGES, *S3A_CONF, 
#                              f"s3://{BUCKET}/scripts/{script_name}", *args]
#                 }
#             }]
#         }
#     ).get_materialize_result()

# @asset(group_name="Marketplace_ETL", ins={"upstream": AssetIn("step_9_FED_formulary_pipeline", dagster_type=Nothing)})
# def step_10_GA_formulary_pipeline(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
#     script_name = "116_changed_ex_formulary_pipeline.py"
#     args = [
#         "--year", "2026",
#         "--plan-puf-csv-path", f"s3a://{BUCKET}/exchange_drugs/Plans/GA/_processed/plan_puf_csv/",
#         "--formulary-csv-base", f"s3a://{BUCKET}/exchange_drugs/Formulary/GA/_processed/formulary_csv/",
#         "--insurances-csv-path", f"s3a://{BUCKET}/helpers/insurances.csv",
#         "--states-csv-path", f"s3a://{BUCKET}/helpers/states.csv",
#         "--output-s3-path", f"s3a://{BUCKET}/exchange_drugs/_processed/formulary_output/GA/"
#     ]

#     if IS_LOCAL:
#         return run_local_spark(context, f"{LOCAL_SCRIPT_BASE}/{script_name}", args)

#     return pipes_emr_client.run(
#         context=context,
#         run_job_flow_params={
#             **EMR_PARAMS, 
#             "Name": "Step-10-GA-Formulary-Pipeline", 
#             "LogUri": "s3://ftf-emr-logs/",
#             "Steps": [{
#                 "Name": script_name,
#                 "HadoopJarStep": {
#                     "Jar": "command-runner.jar",
#                     "Args": ["spark-submit", "--deploy-mode", "cluster", "--master", "yarn", "--packages", COMMON_PACKAGES, *S3A_CONF, 
#                              f"s3://{BUCKET}/scripts/{script_name}", *args]
#                 }
#             }]
#         }
#     ).get_materialize_result()

# # --- Step 5: Final Drug Index Pipeline ---
# @asset(group_name="Marketplace_ETL", ins={"upstream": AssetIn("step_10_GA_formulary_pipeline", dagster_type=Nothing)})
# def step_11_drug_index(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
#     script_name = "117_changed_formulary_drug_index.py"
#     args = [
#         "--ga-exchange-drugs-csv-path", f"s3a://{BUCKET}/exchange_drugs/_processed/exchange_drugs_csv/GA/",
#         "--fed-exchange-drugs-csv-path", f"s3a://{BUCKET}/exchange_drugs/_processed/exchange_drugs_csv/FED/",
#         "--ga-formularies-csv-path", f"s3a://{BUCKET}/exchange_drugs/_processed/formulary_output/GA/",
#         "--fed-formularies-csv-path", f"s3a://{BUCKET}/exchange_drugs/_processed/formulary_output/FED/",
#         "--rxnormga-csv-path", f"s3a://{BUCKET}/helpers/rxnorm.csv",
#         "--medical-conditions-csv-path", f"s3a://{BUCKET}/helpers/medicalconditions.csv",
#         "--states-csv-path", f"s3a://{BUCKET}/helpers/states.csv",
#         "--cmsdrugs-csv-path", f"s3a://{BUCKET}/cmsdrugs/cmsdrugs.csv",
#         "--drugs-csv-path", f"s3a://{BUCKET}/drugs/drugs.csv",
#         "--out-csv-path", f"s3a://{BUCKET}/formulary_drug_index_all",
#         "--out-csv-num-files", "4"
#     ]

#     if IS_LOCAL:
#         return run_local_spark(context, f"{LOCAL_SCRIPT_BASE}/{script_name}", args)

#     return pipes_emr_client.run(
#         context=context,
#         run_job_flow_params={
#             **EMR_PARAMS,
#             "Name": "Step-11-Drug-Index",
#             "LogUri": "s3://ftf-emr-logs/",
#             "Steps": [{
#                 "Name": script_name,
#                 "HadoopJarStep": {
#                     "Jar": "command-runner.jar",
#                     "Args": ["spark-submit", "--deploy-mode", "cluster", "--master", "yarn", "--packages", COMMON_PACKAGES, *S3A_CONF, f"s3://{BUCKET}/scripts/{script_name}", *args]
#                 }
#             }]
#         }
#     ).get_materialize_result()

# defs = Definitions(
#     assets=[step_1_CMS_Download, step_2_CMS_ETL_Pipeline],   #, step_3_FED_plans, step_4_GA_plans, step_5_FED_formulary, step_6_GA_formulary, step_7_FED_drug_pipeline, step_8_GA_drug_pipeline, step_9_FED_formulary_pipeline, step_10_GA_formulary_pipeline, step_11_drug_index],
#     resources={
#         "pipes_emr_client": PipesEMRClient(
#             message_reader=PipesS3MessageReader(
#                 client=boto3.client("s3", region_name="ap-south-1"),
#                 bucket=os.getenv("DAGSTER_PIPES_BUCKET"),
#             )
#         )
#     },
# )


# my_etl_project/definitions.py
import os
import sys
import subprocess
import boto3
from dotenv import load_dotenv
from dagster import (
    AssetExecutionContext,
    Definitions,
    asset,
    define_asset_job,
    open_pipes_session, 
    MetadataValue,
    PipesEnvContextInjector
)

# from dagster_aws.pipes import PipesEMRClient, PipesS3MessageReader
# from dagster_aws.emr import PipesEMRClient
from dagster_pipes import PipesS3MessageWriter
from dagster_aws.pipes import PipesEMRClient, PipesS3MessageReader

load_dotenv()

IS_LOCAL = os.getenv("DAGSTER_IS_LOCAL", "true").lower() == "true"

# ==================== CONFIG ====================
BUCKET = "ftf-etl-test"
SCRIPT_PREFIX = f"s3://{BUCKET}/scripts"
LOCAL_SCRIPT_BASE = "/Users/apple/Documents/PySpark"
DAGSTER_PIPES_BUCKET=os.getenv("DAGSTER_PIPES_BUCKET", "ftf-etl-dagster-pipes-messages")
requirements_path = f"s3://{BUCKET}/scripts/requirements.txt"


EMR_PARAMS = {
    "ReleaseLabel": "emr-7.0.0",          # or your preferred version
    "Applications": [{"Name": "Spark"}],
    "Instances": {
        "InstanceGroups": [
            {
                "Name": "Master",
                "Market": "ON_DEMAND",
                "InstanceRole": "MASTER",
                "InstanceType": "m5.xlarge",
                "InstanceCount": 1,
            }
        ],
        "KeepJobFlowAliveWhenNoSteps": False,
        "TerminationProtected": False,
    },
    "JobFlowRole": "EMR_EC2_DefaultRole",
    "ServiceRole": "EMR_DefaultRole",
    "VisibleToAllUsers": True,
}

COMMON_PACKAGES = "org.apache.hadoop:hadoop-aws:3.4.0,com.amazonaws:aws-java-sdk-bundle:1.12.262"
S3A_CONF = [
    "--conf", "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
    "--conf", "spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
    "--conf", "spark.hadoop.fs.s3a.endpoint=s3.ap-south-1.amazonaws.com",
]

def run_local_spark(context, script_path, args):
    message_reader = PipesS3MessageReader(
        bucket=os.getenv("DAGSTER_PIPES_BUCKET"),
        client=boto3.client("s3")
    )
    with open_pipes_session(
        context=context,
        message_reader=message_reader,
        context_injector=PipesEnvContextInjector()
    ) as session:
        pipes_env_vars = session.get_bootstrap_env_vars()
        
        cmd = [
            "spark-submit",
            "--master", "local[*]",
            "--packages", COMMON_PACKAGES,
            "--conf", "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
            "--conf", "spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
            "--conf", "spark.hadoop.fs.s3a.endpoint=s3.ap-south-1.amazonaws.com", # Use your region
            "--conf", f"spark.pyspark.python={sys.executable}",
            script_path,
            *args
        ]
        
        subprocess.run(
            cmd,
            env={**os.environ, **pipes_env_vars},
            check=True
        )
    yield from session.get_results()

# ==================== ASSETS ====================

@asset(group_name="CMS_ETL")
def step_1_CMS_Download(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
    filename = "111_changed_cms_download_pipeline.py"
    script_path = f"{SCRIPT_PREFIX}/{filename}"

    args = [
        "--url", "https://data.cms.gov/sites/default/files/dataset_zips/05bbc54e01f4d99b7666a047db193da8/Monthly Prescription Drug Plan Formulary and Pharmacy Network Information.zip",  # update with latest or make dynamic
        "--s3_stage_dir", f"s3a://{BUCKET}/cms/input/2025-12/",
        "--base_names", "basic drugs formulary file,plan information,geographic locator file",
        "--detect_zip_by_magic",
        "--local_work_dir", "/tmp",
    ]

    if IS_LOCAL:
        # Use your existing local runner
        return run_local_spark(context, f"{LOCAL_SCRIPT_BASE}/{filename}", args)  # adjust if needed

    # Production: Run on EMR
    return pipes_emr_client.run(
        context=context,
        run_job_flow_params={
            **EMR_PARAMS,
            "Name": "Step-1-CMS-Download",
            "LogUri": "s3://ftf-emr-logs/",
            "Steps": [{
                "Name": "cms_download",
                "HadoopJarStep": {
                    "Jar": "command-runner.jar",
                    "Args": ["spark-submit", "--deploy-mode", "cluster", "--master", "yarn",
                            "--packages", COMMON_PACKAGES, *S3A_CONF, 
                            "--py-files", requirements_path,
                            script_path, 
                            *args]
                }
            }]
        }
    ).get_materialize_result()


@asset(group_name="CMS_ETL", deps=[step_1_CMS_Download])
def step_2_CMS_ETL(context: AssetExecutionContext, pipes_emr_client: PipesEMRClient):
    filename = "112_changed_cms_etl_pipeline.py"
    script_path = f"{SCRIPT_PREFIX}/{filename}"

    args = [
        "--input-mode", "s3",
        "--source-folder", f"s3a://{BUCKET}/cms/input/2025-12/",
        "--formulary-year", "2026",
        "--insurance-id", "1",
        "--created-by", "1",
        "--s3-output-base", f"s3a://{BUCKET}/cms",
        "--s3-output-mode", "overwrite",
        "--states-csv", f"s3a://{BUCKET}/helpers/states.csv",
    ]

    if IS_LOCAL:
        return run_local_spark(context, f"{LOCAL_SCRIPT_BASE}/{filename}", args)

    return pipes_emr_client.run(
        context=context,
        run_job_flow_params={
            **EMR_PARAMS,
            "Name": "Step-2-CMS-ETL",
            "LogUri": "s3://ftf-emr-logs/",
            "Steps": [{
                "Name": "cms_etl",
                "HadoopJarStep": {
                    "Jar": "command-runner.jar",
                    "Args": ["spark-submit", "--deploy-mode", "cluster", "--master", "yarn",
                            "--packages", COMMON_PACKAGES, *S3A_CONF,
                            "--py-files", requirements_path,
                            script_path, *args]
                }
            }]
        }
    ).get_materialize_result()


# ==================== JOB ====================

cms_monthly_job = define_asset_job(
    name="cms_monthly_pipeline",
    selection=[step_1_CMS_Download, step_2_CMS_ETL],
)


# ==================== DEFINITIONS ====================

defs = Definitions(
    assets=[step_1_CMS_Download, step_2_CMS_ETL],
    jobs=[cms_monthly_job],
    resources={
        "pipes_emr_client": PipesEMRClient(
            message_reader=PipesS3MessageReader(
                client=boto3.client("s3", region_name="ap-south-1"),
                bucket=os.getenv("DAGSTER_PIPES_BUCKET")
            )
        ),
    },
)