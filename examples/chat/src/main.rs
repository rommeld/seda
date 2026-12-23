use std::{
    net::{Ipv4Addr, SocketAddrV4},
    sync::Arc,
};

use anyhow::{Context, Result};
use http::StatusCode;
use seda::{App, AppBuilder, Codec, Method, Prefix, Route, WriteError, Writer, input, route};
use tokio::net::TcpListener;
use tower_layer::Layer as _;

use repository::{Repository, Room};

#[cfg(feature = "browser-tests")]
mod browser;
mod repository;
mod request_id;
#[cfg(test)]
mod tests;
mod views;

route!(LIST, GET, "/rooms", {});
route!(SHOW, GET, "/rooms/{room}", { room: u64 });
struct PreviewParams {
    room: u64,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let app = chat()?;
    let path = LIST
        .href(&ListParams {})
        .context("failed to generate room list URL")?;
    let port = std::env::var("SEDA_CHAT_PORT")
        .ok()
        .map(|port| port.parse())
        .transpose()
        .context("invalid SEDA_CHAT_PORT")?
        .unwrap_or(8080);
    let address = SocketAddrV4::new(Ipv4Addr::LOCALHOST, port);
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("failed to bind chat server to {address}"))?;
    let address = listener
        .local_addr()
        .context("failed to get chat server address")?;
    println!("Chat rooms: http://{address}{path}");
    let mut interrupt = Ok(());
    seda::serve(listener, request_id::Layer.layer(app), async {
        interrupt = tokio::signal::ctrl_c().await;
    })
    .await
    .context("HTTP accept failed")?;
    interrupt.context("failed to wait for Ctrl+C")
}

fn chat() -> Result<App> {
    build_chat(
        repository::fixtures(),
        preview_route("/rooms/{room}/preview")?,
    )
}

fn preview_route(path: &'static str) -> Result<Route<PreviewParams>, seda::PathError> {
    Route::new(
        Method::POST,
        path,
        Codec {
            decode: decode_preview,
            encode: encode_preview,
        },
    )
}

fn decode_preview(values: &[String]) -> Option<PreviewParams> {
    Some(PreviewParams {
        room: values.first()?.parse().ok()?,
    })
}

fn encode_preview(params: &PreviewParams) -> Vec<String> {
    vec![params.room.to_string()]
}

#[derive(Clone)]
struct Rooms {
    repository: Repository,
    preview: Arc<Route<PreviewParams>>,
}

impl Rooms {
    fn room(&self, id: u64) -> Result<&Room, WriteError> {
        self.repository
            .room(id)
            .ok_or(WriteError::Public(StatusCode::NOT_FOUND))
    }

    fn page(
        &self,
        id: u64,
        draft: &views::Draft,
        error: Option<&str>,
        preview: bool,
    ) -> Result<seda::Html, WriteError> {
        let room = self.room(id)?;
        let action = self
            .preview
            .action(&PreviewParams { room: id })
            .map_err(|_| WriteError::Public(StatusCode::INTERNAL_SERVER_ERROR))?;
        Ok(views::room(room, &action, draft, error, preview, None))
    }
}

fn build_chat(repository: Repository, preview: Route<PreviewParams>) -> Result<App> {
    let rooms = Rooms {
        repository,
        preview: Arc::new(preview),
    };
    let mut builder = AppBuilder::new();
    #[cfg(feature = "browser-tests")]
    browser::routes(&mut builder);
    builder.scope(Prefix::new("/rooms")?, |req, next| async move {
        let id = req.extensions().get::<request_id::Id>().cloned();
        let mut response = next.run(req).await;
        if let Some(id) = id {
            response.headers_mut().insert("x-room-request-id", id.0);
        }
        response
    });
    let list = rooms.clone();
    builder.writer_route(&LIST, move |_, _, writer| {
        let rooms = list.clone();
        async move {
            let links = rooms
                .repository
                .rooms()
                .iter()
                .map(|room| {
                    SHOW.href(&ShowParams { room: room.id })
                        .map(|href| (room.id, href))
                })
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| WriteError::Public(StatusCode::INTERNAL_SERVER_ERROR))?;
            writer.html(views::list(&links)).await
        }
    });
    let show = rooms.clone();
    builder.writer_route(&SHOW, move |_, ShowParams { room }, writer| {
        let rooms = show.clone();
        async move {
            match rooms.page(room, &views::Draft::default(), None, false) {
                Ok(html) => writer.html(html).await,
                Err(WriteError::Public(StatusCode::NOT_FOUND)) => {
                    writer.text(StatusCode::NOT_FOUND, String::new()).await
                }
                Err(error) => Err(error),
            }
        }
    });
    let submit = rooms.clone();
    builder
        .writer_route(&rooms.preview, move |request, params, writer| {
            let rooms = submit.clone();
            async move { preview_message(rooms, request, params, writer).await }
        })
        .middleware(|mut req, next| async move {
            let id = req.extensions().get::<request_id::Id>().cloned();
            if let Some(id) = id {
                req.extensions_mut().insert(request_id::RoomId(id.0));
            }
            next.run(req).await
        });
    builder.build().context("failed to build chat routes")
}

async fn preview_message(
    rooms: Rooms,
    request: http::Request<hyper::body::Incoming>,
    params: PreviewParams,
    writer: Writer,
) -> Result<(), WriteError> {
    let room = rooms.room(params.room)?;
    let request_id = request
        .extensions()
        .get::<request_id::RoomId>()
        .map(|id| id.0.clone());
    let draft: views::Draft = input::form(request, input::FormLimits::default()).await?;
    let blank = draft.message.trim().is_empty();
    let error = blank.then_some("Enter a message.");
    let action = rooms
        .preview
        .action(&params)
        .map_err(|_| WriteError::Public(StatusCode::INTERNAL_SERVER_ERROR))?;
    let page = views::room(
        room,
        &action,
        &draft,
        error,
        !blank,
        request_id.as_ref().and_then(|id| id.to_str().ok()),
    );
    let status = if blank {
        StatusCode::UNPROCESSABLE_ENTITY
    } else {
        StatusCode::OK
    };
    writer.html_status(status, page).await
}
