use crate::task::TaskResult;

pub async fn run(client: &reqwest::Client, url: &str, body: &[u8]) -> Result<TaskResult, reqwest::Error> {
    let resp = client
        .post(url)
        .header("Content-Type", "application/octet-stream")
        .body(body.to_vec())
        .send()
        .await?;

    Ok(TaskResult::Webhook {
        status: resp.status().as_u16(),
    })
}
