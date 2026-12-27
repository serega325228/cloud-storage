use std::collections::HashMap;

use anyhow::{Context, Result, ensure};
use reqwest::{Method, StatusCode};
use serde::Deserialize;
use serde_json::json;
use uuid::Uuid;

use super::Vectors;

#[derive(Deserialize)]
struct Payload {
    file: Uuid,
    version: Uuid,
}

#[derive(Deserialize)]
struct Point {
    id: Uuid,
    payload: Payload,
    vector: Vec<f32>,
}

fn ordered(
    points: Vec<Point>,
    ids: &[Uuid],
    file: Uuid,
    version: Uuid,
    dimension: Option<usize>,
) -> Result<Vec<Vec<f32>>> {
    ensure!(points.len() == ids.len(), "incomplete vector batch");
    let size = dimension.unwrap_or_else(|| points.first().map_or(0, |p| p.vector.len()));
    ensure!(size > 0, "empty vector");
    let mut vectors = HashMap::with_capacity(points.len());
    for point in points {
        ensure!(
            point.payload.file == file && point.payload.version == version,
            "vector generation mismatch"
        );
        ensure!(
            point.vector.len() == size && point.vector.iter().all(|n| n.is_finite()),
            "invalid vector"
        );
        vectors.insert(point.id, point.vector);
    }
    ids.iter()
        .map(|id| vectors.remove(id).context("missing vector"))
        .collect()
}

impl Vectors {
    pub(crate) async fn clone_batch(
        &self,
        file: Uuid,
        version: Uuid,
        ids: &[Uuid],
    ) -> Result<Vec<Vec<f32>>> {
        #[derive(Deserialize)]
        struct Response {
            result: Vec<Point>,
        }
        let mut response = self
            .request(Method::POST, "/points")
            .json(&json!({"ids": ids, "with_payload": true, "with_vector": true}))
            .send()
            .await?
            .error_for_status()?;
        let mut body = Vec::new();
        while let Some(bytes) = response.chunk().await? {
            ensure!(
                body.len() + bytes.len() <= 8 * 1024 * 1024,
                "vector batch too large"
            );
            body.extend_from_slice(&bytes);
        }
        let response: Response = serde_json::from_slice(&body)?;
        let vectors = ordered(
            response.result,
            ids,
            file,
            version,
            self.dimension.get().copied(),
        )?;
        // Validate the collection before the caller records a possible PUT.
        let size = vectors[0].len();
        let actual = self
            .dimension
            .get_or_try_init(|| self.initialize(size))
            .await?;
        ensure!(*actual == size, "collection dimension mismatch");
        Ok(vectors)
    }

    pub(crate) async fn clear_generation(&self, file: Uuid, version: Uuid) -> Result<()> {
        let response = self
            .request(Method::POST, "/points/delete?wait=true")
            .json(&json!({"filter":{"must":[
                {"key":"file", "match":{"value":file}},
                {"key":"version", "match":{"value":version}}
            ]}}))
            .send()
            .await?;
        if response.status() != StatusCode::NOT_FOUND {
            response.error_for_status()?;
        }
        Ok(())
    }

    pub(crate) async fn unobserved(&self, ids: &mut Vec<Uuid>) -> Result<()> {
        #[derive(Deserialize)]
        struct Id {
            id: Uuid,
        }
        #[derive(Deserialize)]
        struct Response {
            result: Vec<Id>,
        }
        let response = self
            .request(Method::POST, "/points")
            .json(&json!({"ids": ids, "with_payload": false, "with_vector": false}))
            .send()
            .await?;
        if response.status() != StatusCode::NOT_FOUND {
            let response: Response = response.error_for_status()?.json().await?;
            ids.retain(|id| !response.result.iter().any(|point| point.id == *id));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reorders_by_identity_and_rejects_mixed_or_partial_batches() {
        let file = Uuid::new_v4();
        let version = Uuid::new_v4();
        let ids = [Uuid::new_v4(), Uuid::new_v4()];
        let point = |index: usize| Point {
            id: ids[index],
            payload: Payload { file, version },
            vector: vec![index as f32, 1.0],
        };
        let read = |points| ordered(points, &ids, file, version, Some(2));
        assert_eq!(read(vec![point(1), point(0)]).unwrap()[0], [0.0, 1.0]);
        assert!(read(vec![point(0)]).is_err());
        assert!(read(vec![point(1), point(1)]).is_err());
        for mutate in [
            (|p: &mut Point| p.payload.file = Uuid::new_v4()) as fn(&mut Point),
            |p| p.payload.version = Uuid::new_v4(),
            |p| p.id = Uuid::new_v4(),
            |p| p.vector.push(1.0),
            |p| p.vector[0] = f32::NAN,
        ] {
            let mut other = point(1);
            mutate(&mut other);
            assert!(read(vec![point(0), other]).is_err());
        }
    }
}
