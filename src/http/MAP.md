# http

Turns a request into a response with the bytes of a file. Opens no port and checks no rights:
the server and the permissions belong to the application.

- `answer.rs` - the response: ranges, growing files, headers, body
- `link.rs` - temporary signed links
- `mod.rs` - re-exports and an example
- `range.rs` - the `Range` header
