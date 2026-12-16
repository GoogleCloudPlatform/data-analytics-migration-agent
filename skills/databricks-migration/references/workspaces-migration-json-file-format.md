# Format Description

The `migration/workspaces-migration.json` file is a JSON object with a single
top-level key `databricksWorkspacesMappings`, which contains a list of mapping
objects.

## Top-level Structure

-   **`databricksWorkspacesMappings`**: (List of Objects) A list of mappings
    between source Databricks workspaces and destination GCP configurations.

## Workspace Mapping Object

Each object in the `databricksWorkspacesMappings` list has the following
structure:

-   **`source`**: (Object) Defines the source Databricks workspace.
    -   **`region`**: (String) The region of the source workspace.
    -   **`name`**: (String) The name of the source workspace.
    -   **`path`**: (String) The path to the workspace code.
-   **`destination`**: (Object) Defines the destination configuration on GCP.
    -   **`sources`**: (Object) Defines the source code repository
        configuration.
    -   **`type`**: (String) Must be `"GIT"`.
    -   **`localPath`**: (String) The local path or repository name.
    -   **`deployment`**: (Object) Defines the deployment destination
        configuration.
    -   **`type`**: (String) Must be `"GCS"`.
    -   **`bucketName`**: (String) The name of the GCS bucket.
    -   **`remotePath`**: (String) The path within the bucket.

## Workspaces mappings JSON example

```json
{
  "databricksWorkspacesMappings": [
    {
      "source": {
        "region": "useast",
        "name": "Workspace 1",
        "path": "/"
      },
      "destination": {
        "sources": {
          "type": "GIT",
          "localPath": "gcp/git-repo-1"
        },
        "deployment": {
          "type": "GCS",
          "bucketName": "my-bucket",
          "remotePath": "git-repo-1"
        }
      }
    },
    {
      ...
    }
  ]
}
```
