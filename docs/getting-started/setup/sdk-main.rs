use samyama_sdk::{RemoteClient, SamyamaClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = RemoteClient::new("http://localhost:8080");

    client
        .query(
            "default",
            "CREATE (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'})",
        )
        .await?;

    let result = client
        .query(
            "default",
            "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name AS person, b.name AS knows",
        )
        .await?;

    println!("{:?}", result.records);
    Ok(())
}
