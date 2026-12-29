use cat_cafe::{Cafe, web};
use mongodb::Client;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let uri = std::env::var("FIREHAWK_MONGODB_URI")
        .unwrap_or_else(|_| "mongodb://127.0.0.1:27017".into());
    let origin =
        std::env::var("CAT_CAFE_ORIGIN").unwrap_or_else(|_| "http://localhost:5173".into());
    let client = Client::with_uri_str(uri).await?;
    let cafe = Cafe::new(&client.database("cat_cafe")).await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:3001").await?;
    println!("Cat Café WebSocket listening on ws://localhost:3001/ws");
    axum::serve(listener, web::app(cafe, origin)?).await?;
    Ok(())
}
