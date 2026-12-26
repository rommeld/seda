use crate::{
    LIVE, LiveParams, SET, SetParams,
    model::{LABELS, Snapshot, TaskId},
};
use maud::{DOCTYPE, html};
use seda::Html;

fn tasks(state: &Snapshot) -> Html {
    let completed = state.done.iter().filter(|v| **v).count();
    Html::from_maud(html! {
        section id="tasks" data-revision=(state.revision) {
            output aria-live="polite" { (completed) " of " (LABELS.len()) " complete" }
            @for (i,label) in LABELS.iter().enumerate(){
                @let task=TaskId(i as u32+1);
                @let action=SET.action(&SetParams{task}).expect("numeric task");
                form id=(format!("row-{task}")) action=(action.url) method=(action.method.as_str()) {
                    label {input id=(format!("task-{task}")) type="checkbox" name="done" value="true" checked[state.done[i]]; (label)}
                    button type="submit" {"Save"}
                }
            }
        }
    })
}

pub fn page(state: &Snapshot) -> Html {
    let url = LIVE.href(&LiveParams {}).expect("live route");
    Html::from_maud(html! {
        (DOCTYPE) html lang="en" {
            head {meta charset="utf-8";meta name="viewport" content="width=device-width, initial-scale=1";title {"Seda · Task board"}
                style {(Html::trusted_markup(include_str!("board.css").to_owned()))}
                script type="module" {(Html::trusted_markup(include_str!("board.js").to_owned()))}
            }
            body {main id="board" data-init="@watchBoard()" data-live-url=(url) {
                header {"Seda. / The editorial desk"}
                h1 {"Task board"}
                (tasks(state))
                p id="notice" role="status" {}
            }}
        }
    })
}

pub fn event(state: &Snapshot) -> String {
    let fragment = tasks(state);
    format!(
        "event: datastar-patch-elements\ndata: elements {}\n\n",
        fragment.as_str()
    )
}
