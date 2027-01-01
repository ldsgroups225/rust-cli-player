//! The YouTube search window: what was typed, what was found, what is highlighted.

use crate::youtube::{self, Answer, Found};
use ratatui::widgets::ListState;
use std::sync::mpsc::{Receiver, TryRecvError};

#[derive(Default)]
pub struct YoutubeBrowser {
    pub query: String,
    pub results: Vec<Found>,
    pub state: ListState,
    pub error: Option<String>,
    /// The query `results` (or the pending answer) belong to.
    searched: String,
    pending: Option<Receiver<Answer>>,
}

impl YoutubeBrowser {
    pub fn is_searching(&self) -> bool {
        self.pending.is_some()
    }

    /// A search for the current text has come back empty.
    pub fn found_nothing(&self) -> bool {
        !self.searched.is_empty()
            && !self.is_searching()
            && self.error.is_none()
            && self.results.is_empty()
    }

    /// Enter: look up a newly typed text, otherwise return the highlighted result.
    pub fn submit(&mut self) -> Option<Found> {
        let query = self.query.trim().to_string();
        if query.is_empty() {
            return None;
        }
        if query == self.searched && (self.is_searching() || !self.results.is_empty()) {
            return self.results.get(self.state.selected()?).cloned();
        }
        self.wait_for(youtube::search(&query), query);
        None
    }

    /// Go back to the text the shown results belong to.
    pub fn restore_query(&mut self) {
        self.query.clone_from(&self.searched);
    }

    fn wait_for(&mut self, answer: Receiver<Answer>, query: String) {
        self.pending = Some(answer);
        self.searched = query;
        self.results.clear();
        self.error = None;
        self.state = ListState::default();
    }

    /// Take in the answer of a running search, if it has come.
    pub fn poll(&mut self) {
        let answer = match self.pending.as_ref().map(Receiver::try_recv) {
            None | Some(Err(TryRecvError::Empty)) => return,
            Some(Ok(answer)) => answer,
            Some(Err(TryRecvError::Disconnected)) => Err("search stopped".into()),
        };
        self.pending = None;
        match answer {
            Ok(found) => {
                self.state.select((!found.is_empty()).then_some(0));
                self.results = found;
            }
            Err(e) => self.error = Some(e),
        }
    }

    pub fn move_sel(&mut self, delta: isize) {
        let len = self.results.len() as isize;
        if len > 0 {
            let cur = self.state.selected().unwrap_or(0) as isize;
            self.state
                .select(Some((cur + delta).rem_euclid(len) as usize));
        }
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use std::sync::mpsc::sync_channel;

    pub fn found(id: &str, title: &str) -> Found {
        Found {
            path: youtube::track_path(id).unwrap(),
            title: title.into(),
            duration: None,
        }
    }

    /// A window whose search for `query` has just been answered.
    pub fn answered(query: &str, answer: Answer) -> YoutubeBrowser {
        let (tx, rx) = sync_channel(1);
        let mut b = YoutubeBrowser {
            query: query.into(),
            ..Default::default()
        };
        b.wait_for(rx, query.into());
        assert!(b.is_searching());
        tx.send(answer).unwrap();
        b.poll();
        b
    }

    #[test]
    fn enter_picks_the_highlighted_result_of_the_same_text() {
        let two = vec![found("aaaaaaaaaaa", "A"), found("bbbbbbbbbbb", "B")];
        let mut b = answered("x", Ok(two));
        b.move_sel(1);
        assert_eq!(b.submit().unwrap().title, "B");
        b.move_sel(1);
        assert_eq!(b.submit().unwrap().title, "A");
    }

    #[test]
    fn an_answer_can_be_empty_or_an_error() {
        let b = answered("x", Ok(vec![]));
        assert!(b.found_nothing());
        let b = answered("x", Err("offline".into()));
        assert!(!b.found_nothing());
        assert_eq!(b.error.as_deref(), Some("offline"));
    }

    #[test]
    fn an_empty_text_searches_nothing() {
        let mut b = YoutubeBrowser::default();
        assert_eq!(b.submit(), None);
        assert!(!b.is_searching());
    }
}
