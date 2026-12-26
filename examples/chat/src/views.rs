use maud::{DOCTYPE, html};
use seda::{Action, Html};

use crate::repository::Room;

#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Draft {
    pub message: String,
    pub submission_key: String,
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub agent_id: Vec<i64>,
    #[serde(skip)]
    pub agents: Vec<(i64, String)>,
    #[serde(skip)]
    pub files: Option<Vec<String>>,
}

#[cfg(any(debug_assertions, test))]
pub fn login(client: &crate::live::Client) -> Html {
    document(
        "Local login",
        client,
        false,
        Html::from_maud(html! {
            h1 {"Local login"}
            p.intro { "Choose a profile to enter the reading room." }
            div.directory {
                @for (id,name) in [(1,"Alice"),(2,"Bob"),(3,"Eve")] {
                    form method="post" action=(format!("/login/{id}")) {button type="submit" {(name)}}
                }
            }
        }),
    )
}

fn document(title: &str, client: &crate::live::Client, live: bool, content: Html) -> Html {
    Html::from_maud(html! { (DOCTYPE) html lang="en" {
        head { meta charset="utf-8"; title { (title) }
            meta name="viewport" content="width=device-width, initial-scale=1";
            link rel="stylesheet" href=(&client.stylesheet);
            @if live {
                script type="importmap" { (Html::trusted_markup(client.import_map.clone())) }
                script type="module" src=(&client.url) {}
            }
        }
        body {
            header {
                div.brand { "Seda" em { "." } }
                @if live { a href="/rooms" { "← All rooms" } }
                @else { span { "Private correspondence" } }
            }
            main {
                aside aria-hidden="true" {
                    span { "The dispatch" }
                    (Html::trusted_markup(include_str!("../assets/flight.svg").to_owned()))
                    i { "From one desk to another." }
                }
                article { (content) }
            }
        }
    } })
}

pub fn list(links: &[(i64, String)], client: &crate::live::Client) -> Html {
    document(
        "Rooms",
        client,
        false,
        Html::from_maud(html! {
            h1 { "Rooms" }
            @if links.is_empty() {
                p { "You aren't a member of any rooms yet." }
            } @else {
                p.intro { "Choose a conversation." }
                ul.directory { @for (id, href) in links { li { a href=(href) { "Room " (id) } } } }
            }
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
        client,
        true,
        Html::from_maud(html! {
            section id=(format!("room-{}", room.id)) data-init="@chatLive()" data-live-url=(live) {
                div.heading {
                    h1 { (&title) }
                    div { span id="connection" role="status" {} button id="reconnect" type="button" hidden { "Reconnect" } }
                }
                div id="announcements" aria-live="polite" {}
                (timeline(room,&draft.csrf))
                (composer(action, draft, error))
                @if let Some(files) = &draft.files {
                    div id="attachments" {
                    form method="post" enctype="multipart/form-data" action=(format!("/rooms/{}/files",room.id)) {
                        input type="hidden" name="csrf" value=(&draft.csrf);
                        input type="hidden" name="submission_key" value=(crate::session::token());
                        input type="file" name="file" required;
                        button type="submit" { "Upload attachment" }
                    }
                    @for id in files {
                        a href=(format!("/rooms/{}/files/{id}",room.id)) { "Attachment " (id) }
                    }
                    }
                }
                @if let Some(id) = request_id { small id="request-id" { (id) } }
            }
        }),
    )
}

pub fn timeline(room: &Room, csrf: &str) -> Html {
    let _timer = crate::telemetry::Timer::new("chat.timeline.render.duration", "timeline");
    let _span = tracing::info_span!("chat.timeline.render").entered();
    const WRAPPER_AND_HEADER_BYTES: usize = 256;
    let mut remaining = seda::LiveLimits::PATCH_BYTES - WRAPPER_AND_HEADER_BYTES;
    let mut rows = Vec::new();
    for message in room.messages.iter().rev() {
        let row = message_row(room.id, message, csrf);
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

pub fn message_row(room: i64, message: &crate::repository::Message, csrf: &str) -> Html {
    Html::from_maud(html! {
        li id=(format!("message-{}-{}", room, message.sequence)) {
            (message_content(&message.author, &message.body))
            small {
                @if message.agent.is_some() {"Agent"} @else {"Human"}
                @if let Some(question)=message.trigger_sequence {" · reply to #" (question)}
                @if let Some(previous)=message.predecessor {" · retry of #" (previous)}
                " · #" (message.sequence) " "
            }
            span { (&message.state) }
            @if message.owned { (controls(room,message.sequence,&message.state,csrf)) }
        }
    })
}

fn controls(room: i64, run: i64, state: &str, csrf: &str) -> Html {
    let (action, label, note) = match state {
        "Queued" | "Streaming" => (
            crate::CANCEL.action(&crate::CancelParams { room, run }),
            "Cancel",
            "Remote processing may continue.",
        ),
        "Failed" | "Interrupted" => (
            crate::RETRY.action(&crate::RetryParams { room, run }),
            "Retry",
            "Uses the original history and settings.",
        ),
        _ => return Html::from_maud(html! {}),
    };
    Html::from_maud(html! {
        form method="post" action=(action.expect("run route").url) data-on:submit__prevent="@chatControl()" {
            input type="hidden" name="csrf" value=(csrf);
            input type="hidden" name="submission_key" value=(crate::session::token());
            button type="submit" {(label)} small {(note)}
        }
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
            textarea id="message" name="message" placeholder="Write a message…" aria-invalid=[error.map(|_| "true")] aria-describedby=[described_by] {
                ("\n") (&draft.message)
            }
            @if let Some(error) = error { p id="message-error" { (error) } }
            @if !draft.agents.is_empty() {
                fieldset {
                    legend { "Reply from" }
                    @for (id,name) in &draft.agents {
                        label { input type="checkbox" name="agent_id" value=(id) checked[draft.agent_id.contains(id)]; (name) }
                    }
                    p { "Leave both unchecked for humans only. Each selected agent receives your message and recent completed messages with speaker names." }
                }
            }
            input type="hidden" name="submission_key" value=(&draft.submission_key);
            input type="hidden" name="csrf" value=(&draft.csrf);
            p role="status" data-send-status {}
            button type="submit" { "Send" }
        }
    })
}
