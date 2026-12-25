use maud::{DOCTYPE, html};
use seda::{Action, Html};

use crate::repository::Room;

#[derive(Default, serde::Deserialize)]
pub struct Draft {
    pub message: String,
    pub submission_key: String,
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub agent_id: Vec<i64>,
    #[serde(skip)]
    pub agents: Vec<(i64, String)>,
}

#[cfg(any(debug_assertions, test))]
pub fn login() -> Html {
    layout(
        "Local login",
        Html::from_maud(html! {
            h1 {"Local login"}
            @for (id,name) in [(1,"Alice"),(2,"Bob"),(3,"Eve")] {
                form method="post" action=(format!("/login/{id}")) {button type="submit" {(name)}}
            }
        }),
    )
}

fn layout(title: &str, content: Html) -> Html {
    document(title, None, content)
}

fn document(title: &str, client: Option<&crate::live::Client>, content: Html) -> Html {
    Html::from_maud(html! { (DOCTYPE) html lang="en" {
        head { meta charset="utf-8"; title { (title) }
            @if let Some(client) = client {
                script type="importmap" { (Html::trusted_markup(client.import_map.clone())) }
                script type="module" src=(&client.url) {}
            }
        }
        body { main { (content) } }
    } })
}

pub fn list(links: &[(i64, String)]) -> Html {
    layout(
        "Rooms",
        Html::from_maud(html! {
            h1 { "Rooms" }
            ul { @for (id, href) in links { li { a href=(href) { "Room " (id) } } } }
        }),
    )
}

pub fn room(
    room: &Room,
    action: &Action,
    draft: &Draft,
    error: Option<&str>,
    request_id: Option<&str>,
    client: &crate::live::Client,
) -> Html {
    let title = format!("Room {}", room.id);
    let live = crate::live::LIVE
        .href(&crate::live::LiveParams { room: room.id })
        .expect("room live route");
    document(
        &title,
        Some(client),
        Html::from_maud(html! {
            section id=(format!("room-{}", room.id)) data-init="@chatLive()" data-live-url=(live) {
                h1 { (&title) }
                div { span id="connection" role="status" {} button id="reconnect" type="button" hidden { "Reconnect" } }
                (timeline(room))
                (composer(action, draft, error))
                @if let Some(id) = request_id { small id="request-id" { (id) } }
            }
        }),
    )
}

pub fn timeline(room: &Room) -> Html {
    let _timer = crate::telemetry::Timer::new("chat.timeline.render.duration", "timeline");
    let _span = tracing::info_span!("chat.timeline.render").entered();
    const WRAPPER_AND_HEADER_BYTES: usize = 256;
    let mut remaining = seda::LiveLimits::PATCH_BYTES - WRAPPER_AND_HEADER_BYTES;
    let mut rows = Vec::new();
    for message in room.messages.iter().rev() {
        let row = Html::from_maud(html! {
            li id=(format!("message-{}-{}", room.id, message.sequence)) {
                (message_content(&message.author, &message.body))
                span { (&message.state) }
            }
        });
        let charge = row.as_str().len()
            + row.as_str().matches(['\r', '\n']).count() * "data: elements ".len();
        let Some(left) = remaining.checked_sub(charge) else {
            break;
        };
        remaining = left;
        rows.push(row);
    }
    Html::from_maud(html! {
        ol id="timeline" aria-label="Messages" style="max-height: 24rem; overflow: auto" { @for row in rows.iter().rev() {(row)} }
    })
}

fn message_content(author: &str, body: &str) -> Html {
    Html::from_maud(html! { strong { (author) } p style="white-space: pre-wrap" { (body) } })
}

pub fn composer(action: &Action, draft: &Draft, error: Option<&str>) -> Html {
    let described_by = error.map(|_| "message-error");
    Html::from_maud(html! {
        form id="composer" aria-label="Message composer" method=(action.method.as_str()) action=(&action.url) data-on:submit__prevent="@chatSend()" {
            label for="message" { "Message" }
            textarea id="message" name="message" aria-invalid=[error.map(|_| "true")] aria-describedby=[described_by] {
                ("\n") (&draft.message)
            }
            @if let Some(error) = error { p id="message-error" { (error) } }
            @if !draft.agents.is_empty() {
                fieldset {
                    legend { "Reply from" }
                    label { input type="radio" name="agent_id" value="0" checked[!draft.agents.iter().any(|(id,_)|draft.agent_id.contains(id))]; "Humans only" }
                    @for (id,name) in &draft.agents {
                        label { input type="radio" name="agent_id" value=(id) checked[draft.agent_id.contains(id)]; (name) }
                    }
                    p { "The local agent receives your message and recent completed messages with speaker names." }
                }
            }
            input type="hidden" name="submission_key" value=(&draft.submission_key);
            input type="hidden" name="csrf" value=(&draft.csrf);
            p role="status" data-send-status {}
            button type="submit" { "Send" }
        }
    })
}
