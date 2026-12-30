//! Serves files over HTTP: answers with ranges for players, and temporary signed links.
//!
//! It opens no port. The application routes a request here from its own server:
//!
//! ```ignore
//! async fn media(State(app): State<App>, Path(token): Path<String>, method: Method,
//!                headers: HeaderMap) -> Response<axum::body::Body> {
//!     serve_link(&app.store, &app.links, &token, &method, &headers).await.map(axum::body::Body::new)
//! }
//! ```

mod answer;
mod link;
mod range;

pub use crate::types::Disposition;
pub use answer::{FileBody, serve_file, serve_link};
pub use link::{Link, LinkError, LinkSigner};
