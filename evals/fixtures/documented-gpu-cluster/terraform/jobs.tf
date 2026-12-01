resource "databricks_job" "adapt" {
  name = "adapt_order_embeddings"

  job_cluster {
    job_cluster_key = "gpu"
    new_cluster {
      spark_version = "15.4.x-gpu-ml-scala2.12"
      node_type_id  = "g5.xlarge"
      num_workers   = 1
    }
  }

  task {
    task_key        = "embed"
    job_cluster_key = "gpu"
    max_retries     = 2
    notebook_task {
      notebook_path = "/Repos/acme/pipelines/adapt/embed"
      base_parameters = {
        start_date = "{{job.parameters.start_date}}"
        end_date   = "{{job.parameters.end_date}}"
      }
    }
  }
}
