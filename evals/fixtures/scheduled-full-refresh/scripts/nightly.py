from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
# Rebuild everything every night so the tables never drift.
w.pipelines.start_update(pipeline_id="1234-abcd", full_refresh=True)
