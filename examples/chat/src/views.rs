use maud::{DOCTYPE, html};
use seda::{Action, Html};

use crate::repository::{Room, State};

#[derive(Default, serde::Deserialize)]
pub struct Draft {
    pub message: String,
    #[serde(default)]
    pub agent_id: Vec<u64>,
}

impl State {
    fn label(self) -> &'static str {
        match self {
            Self::Queued => "Queued",
            Self::Streaming => "Streaming",
            Self::Complete => "Complete",
            Self::Failed => "Failed",
        }
    }
}

fn layout(title: &str, content: Html) -> Html {
    Html::from_maud(html! { (DOCTYPE) html lang="en" {
        head { meta charset="utf-8"; title { (title) } }
        body { main { (content) } }
    } })
}

pub fn list(links: &[(u64, String)]) -> Html {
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
    preview: bool,
    request_id: Option<&str>,
) -> Html {
    let title = format!("Room {}", room.id);
    layout(
        &title,
        Html::from_maud(html! {
            h1 { (&title) }
            (timeline(room))
            (composer(action, draft, error))
            @if preview {
                section id="preview" aria-label="Message preview" { h2 { "Preview" } (message_content("Alice", &draft.message)) }
            }
            @if let Some(id) = request_id { small id="request-id" { (id) } }
        }),
    )
}

fn timeline(room: &Room) -> Html {
    Html::from_maud(html! {
        ol aria-label="Messages" { @for message in &room.messages {
            li id=(format!("message-{}-{}", room.id, message.sequence)) {
                (message_content(message.author, &message.body))
                span { (message.state.label()) }
            }
        } }
    })
}

fn message_content(author: &str, body: &str) -> Html {
    Html::from_maud(html! { strong { (author) } p style="white-space: pre-wrap" { (body) } })
}

fn composer(action: &Action, draft: &Draft, error: Option<&str>) -> Html {
    let described_by = error.map(|_| "message-error");
    Html::from_maud(html! {
        form aria-label="Message composer" method=(action.method.as_str()) action=(&action.url) {
            label for="message" { "Message" }
            textarea id="message" name="message" aria-invalid=[error.map(|_| "true")] aria-describedby=[described_by] {
                ("\n") (&draft.message)
            }
            @if let Some(error) = error { p id="message-error" { (error) } }
            fieldset {
                legend { "Agents" }
                @for id in [2, 7] { label {
                    input type="checkbox" name="agent_id" value=(id) checked[draft.agent_id.contains(&id)];
                    "Agent " (id)
                } }
                @for id in draft.agent_id.iter().filter(|id| ![2, 7].contains(id)) {
                    input type="hidden" name="agent_id" value=(id);
                }
            }
            button type="submit" { "Preview" }
        }
    })
}
