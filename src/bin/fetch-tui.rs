use anyhow::{Result, ensure};
use clap::Parser;
use crossterm::{
    event::{self, Event, KeyCode, KeyEventKind},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use ratatui::{
    Terminal,
    backend::CrosstermBackend,
    layout::{Constraint, Layout},
    widgets::{Block, Cell, Paragraph, Row, Table, TableState},
};
use serde_json::Value;
use std::{io, path::PathBuf, time::Duration};
#[derive(Parser)]
struct Args {
    #[arg(long, default_value_t = 8765)]
    port: u16,
    #[arg(long)]
    token_file: PathBuf,
}
struct Restore;
impl Drop for Restore {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), LeaveAlternateScreen, crossterm::cursor::Show);
    }
}
#[tokio::main]
async fn main() -> Result<()> {
    let a = Args::parse();
    use std::io::Read;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    let f = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(a.token_file)?;
    let m = f.metadata()?;
    ensure!(
        m.is_file()
            && m.nlink() == 1
            && m.uid() == rustix::process::geteuid().as_raw()
            && m.mode() & 0o077 == 0
            && m.len() <= 128,
        "unsafe token"
    );
    let mut token = String::new();
    f.take(129).read_to_string(&mut token)?;
    let token = token.trim();
    ensure!(
        token.len() == 64 && token.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid token"
    );
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(3))
        .build()?;
    let url = format!("http://127.0.0.1:{}/api/v1/jobs", a.port);
    enable_raw_mode()?;
    let _restore = Restore;
    execute!(io::stdout(), EnterAlternateScreen)?;
    let mut terminal = Terminal::new(CrosstermBackend::new(io::stdout()))?;
    let mut selected = 0usize;
    let mut selected_id: Option<String> = None;
    let mut previous = std::collections::HashMap::<String, (u64, std::time::Instant)>::new();
    let mut status = String::new();
    loop {
        let jobs = match client.get(&url).bearer_auth(token).send().await {
            Ok(r) if r.status().is_success() => r
                .json::<Value>()
                .await
                .ok()
                .and_then(|v| {
                    v.as_array()
                        .cloned()
                        .or_else(|| v.get("jobs")?.as_array().cloned())
                })
                .unwrap_or_default(),
            _ => {
                status = "API unavailable".into();
                Vec::new()
            }
        };
        if let Some(id) = &selected_id
            && let Some(i) = jobs
                .iter()
                .position(|j| j["id"].as_str() == Some(id.as_str()))
        {
            selected = i;
        }
        selected = selected.min(jobs.len().saturating_sub(1));
        let now = std::time::Instant::now();
        let mut rates = std::collections::HashMap::new();
        let mut next = std::collections::HashMap::new();
        for j in &jobs {
            if let Some(id) = j["id"].as_str() {
                let bytes = j["downloaded"].as_u64().unwrap_or(0);
                if let Some((old, at)) = previous.get(id) {
                    let elapsed = now.duration_since(*at).as_secs_f64();
                    if elapsed > 0.0 && bytes >= *old {
                        rates.insert(id.to_owned(), (bytes - *old) as f64 / elapsed);
                    }
                }
                next.insert(id.to_owned(), (bytes, now));
            }
        }
        previous = next;
        terminal.draw(|f| {
            let areas = Layout::vertical([
                Constraint::Length(3),
                Constraint::Min(3),
                Constraint::Length(3),
            ])
            .split(f.area());
            f.render_widget(
                Paragraph::new(format!(
                    "fetchd | {} jobs | localhost:{}",
                    jobs.len(),
                    a.port
                ))
                .block(Block::bordered()),
                areas[0],
            );
            let rows = jobs.iter().map(|j| {
                Row::new(
                    [
                        "state",
                        "engine",
                        "destination",
                        "progress",
                        "speed",
                        "eta",
                        "attempts",
                    ]
                    .map(|k| {
                        let bytes = j["downloaded"].as_u64().unwrap_or(0);
                        let total = j["total_bytes"]
                            .as_u64()
                            .or_else(|| j["expected_size"].as_u64());
                        let rate = j["bytes_per_second"].as_f64().unwrap_or_else(|| {
                            j["id"]
                                .as_str()
                                .and_then(|id| rates.get(id))
                                .copied()
                                .unwrap_or(0.0)
                        });
                        if k == "progress" {
                            return Cell::from(match total {
                                Some(n) if n > 0 => {
                                    format!("{:.1}%", (bytes as f64 / n as f64 * 100.0).min(100.0))
                                }
                                _ => format!("{:.1} MiB", bytes as f64 / 1048576.0),
                            });
                        }
                        if k == "speed" {
                            return Cell::from(if rate > 0.0 {
                                format!("{:.1} MiB/s", rate / 1048576.0)
                            } else {
                                "—".into()
                            });
                        }
                        if k == "eta" {
                            return Cell::from(match total {
                                Some(n) if rate > 0.0 => {
                                    format!("{:.0}s", n.saturating_sub(bytes) as f64 / rate)
                                }
                                _ => "—".into(),
                            });
                        }
                        if k == "destination" {
                            return Cell::from(
                                j[k].as_str()
                                    .and_then(|v| std::path::Path::new(v).file_name())
                                    .and_then(|v| v.to_str())
                                    .unwrap_or("")
                                    .to_owned(),
                            );
                        }
                        Cell::from(
                            j[k].as_str()
                                .map(str::to_owned)
                                .unwrap_or_else(|| j[k].to_string()),
                        )
                    }),
                )
            });
            let table = Table::new(
                rows,
                [
                    Constraint::Length(12),
                    Constraint::Length(9),
                    Constraint::Min(15),
                    Constraint::Length(12),
                    Constraint::Length(12),
                    Constraint::Length(9),
                    Constraint::Length(9),
                ],
            )
            .header(Row::new([
                "State",
                "Engine",
                "Destination",
                "Progress",
                "Speed",
                "ETA",
                "Attempts",
            ]))
            .block(Block::bordered())
            .row_highlight_style(
                ratatui::style::Style::default().add_modifier(ratatui::style::Modifier::REVERSED),
            );
            let mut state = TableState::default().with_selected(if jobs.is_empty() {
                None
            } else {
                Some(selected)
            });
            f.render_stateful_widget(table, areas[1], &mut state);
            f.render_widget(
                Paragraph::new(format!(
                    "↑↓ Select | p Pause | r Resume | t Retry | c Cancel | q Quit | {status}"
                ))
                .block(Block::bordered()),
                areas[2],
            );
        })?;
        if event::poll(Duration::from_millis(750))?
            && let Event::Key(k) = event::read()?
            && k.kind == KeyEventKind::Press
        {
            match k.code {
                KeyCode::Char('q') => break,
                KeyCode::Up => selected = selected.saturating_sub(1),
                KeyCode::Down => selected = (selected + 1).min(jobs.len().saturating_sub(1)),
                KeyCode::Char(c @ ('p' | 'r' | 't' | 'c')) => {
                    if let Some(id) = jobs
                        .get(selected)
                        .and_then(|j| j["id"].as_str())
                        .filter(|s| uuid::Uuid::parse_str(s).is_ok())
                    {
                        let action = match c {
                            'p' => "pause",
                            'r' => "resume",
                            'c' => "cancel",
                            _ => "retry",
                        };
                        status = match client
                            .post(format!("{url}/{id}/control"))
                            .bearer_auth(token)
                            .json(&serde_json::json!({"action":action}))
                            .send()
                            .await
                        {
                            Ok(r) if r.status().is_success() => format!("{action} accepted"),
                            _ => format!("{action} rejected"),
                        };
                    }
                }
                _ => {}
            }
        }
        selected_id = jobs
            .get(selected)
            .and_then(|j| j["id"].as_str())
            .map(str::to_owned);
    }
    Ok(())
}
