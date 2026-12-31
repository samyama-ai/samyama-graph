import { SamyamaClient, type QueryResult } from "samyama-sdk";

const client = SamyamaClient.connectHttp("http://localhost:8080");

await client.query(
  "CREATE (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'})"
);

const result: QueryResult = await client.query(
  "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name AS person, b.name AS knows"
);

for (const [person, knows] of result.records as [string, string][]) {
  console.log(`${person} knows ${knows}`);
}
