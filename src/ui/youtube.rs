//! The YouTube search window.

use super::{fmt_time, render_list_scrollbar};
use crate::{
    hitmap::HitMap,
    i18n::{char_width, display_width},
    App,
};
use ratatui::{
    layout::{Constraint, Layout, Rect},
    style::{Modifier, Style, Stylize},
    text::{Line, Span},
    widgets::{Block, BorderType, Borders, Clear, List, ListItem, Paragraph},
    Frame,
};

impl App {
    pub(super) fn draw_youtube(&mut self, f: &mut Frame, hits: &mut HitMap, area: Rect) {
        let t = self.theme;
        let s = self.lang.strings();
        let Some(b) = self.youtube.as_mut() else {
            return;
        };
        let w = 82.min(area.width.saturating_sub(2)).max(40.min(area.width));
        let h = area.height.saturating_sub(4).clamp(10, 20).min(area.height);
        let r = Rect {
            x: area.x + (area.width - w) / 2,
            y: area.y + (area.height - h) / 2,
            width: w,
            height: h,
        };
        f.render_widget(Clear, r);
        let block = Block::default()
            .borders(Borders::ALL)
            .border_type(BorderType::Rounded)
            .border_style(t.accent)
            .style(Style::new().bg(t.bg_surface).fg(t.text_primary))
            .title(Line::from(" YouTube ").fg(t.teal).bold())
            .title_bottom(Line::from(s.yt_hint).fg(t.text_muted));
        hits.youtube_open = true;
        hits.youtube_modal = r;
        let inner = block.inner(r);
        f.render_widget(block, r);
        if inner.height < 4 {
            return;
        }
        let [search_r, _, list_r] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Min(1),
        ])
        .areas(inner);

        let text = if b.query.is_empty() {
            Span::styled(s.yt_placeholder, Style::new().fg(t.text_muted))
        } else {
            Span::styled(b.query.clone(), Style::new().fg(t.text_primary).bold())
        };
        f.render_widget(
            Paragraph::new(Line::from(vec![
                Span::styled(" ⌕ ", Style::new().fg(t.teal).bold()),
                text,
                Span::styled("▏", Style::new().fg(t.teal)),
            ])),
            search_r,
        );

        let note = if b.is_searching() {
            Some(Span::styled(s.yt_searching, Style::new().fg(t.text_muted)))
        } else if let Some(e) = &b.error {
            Some(format!("{}: {e}", s.err_youtube).red())
        } else if b.found_nothing() {
            Some(Span::styled(s.yt_empty, Style::new().fg(t.text_muted)))
        } else {
            None
        };
        if let Some(note) = note {
            f.render_widget(Paragraph::new(Line::from(vec![" ".into(), note])), list_r);
            return;
        }

        hits.youtube_list = list_r;
        let inner_w = list_r.width as usize;
        let items: Vec<ListItem> = b
            .results
            .iter()
            .map(|item| {
                let length = item.duration.map(fmt_time);
                let right = format!(" {} ", length.as_deref().unwrap_or(s.yt_live));
                let room = inner_w.saturating_sub(display_width(&right) + 1);
                let mut name = String::new();
                let mut used = 0;
                for c in item.title.chars() {
                    if used + char_width(c) > room {
                        break;
                    }
                    used += char_width(c);
                    name.push(c);
                }
                ListItem::new(Line::from(vec![
                    Span::raw(" "),
                    Span::raw(name),
                    Span::raw(" ".repeat(room - used)),
                    Span::styled(right, Style::new().fg(t.teal).bold()),
                ]))
            })
            .collect();
        f.render_stateful_widget(
            List::new(items)
                .highlight_style(Style::new().bg(t.bg_highlight).add_modifier(Modifier::BOLD)),
            list_r,
            &mut b.state,
        );
        hits.youtube_offset = b.state.offset();
        let total = b.results.len();
        render_list_scrollbar(f, r, list_r, total, hits.youtube_offset, t.accent, t);
    }
}
