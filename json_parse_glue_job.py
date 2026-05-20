from awsglue.utils import getResolvedOptions
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality

args = getResolvedOptions(sys.argv, ['JOB_NAME','input_path', 'output_path'])
input_path = args['input_path']
output_path = args['output_path']
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0,
        IsComplete "firstname",
        ColumnValues "state" in ["NY","CA","TZ"]
    ]
"""

# Script generated for node AWS Glue Data Catalog
AWSGlueDataCatalog_node1779258507952 = glueContext.create_dynamic_frame.from_catalog(database="lab2_db", table_name="lab2", transformation_ctx="AWSGlueDataCatalog_node1779258507952")

# Script generated for node Change Schema
ChangeSchema_node1779258740745 = ApplyMapping.apply(frame=AWSGlueDataCatalog_node1779258507952, mappings=[("firstname", "string", "firstname", "string"), ("city", "string", "city", "string"), ("state", "string", "state", "string"), ("lastname", "string", "lastname", "string"), ("country", "string", "country", "string")], transformation_ctx="ChangeSchema_node1779258740745")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=ChangeSchema_node1779258740745, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1779258362081", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1779259022325 = glueContext.write_dynamic_frame.from_options(frame=ChangeSchema_node1779258740745, connection_type="s3", format="glueparquet", connection_options={"path": output_path, "partitionKeys": []}, format_options={"compression": "snappy"}, transformation_ctx="AmazonS3_node1779259022325")

job.commit()