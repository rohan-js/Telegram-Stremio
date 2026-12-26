//! UTF-8 XML-escaped Kodi `.nfo` emitter (`<movie>`, `<tvshow>`, `<episodedetails>`).

use std::fmt::Write;

/// Escape XML text/attribute content and strip illegal XML 1.0 control characters.
pub fn xml_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        // Filter illegal XML 1.0 control chars (allow \t, \n, \r).
        let code = ch as u32;
        if code < 0x20 && ch != '\t' && ch != '\n' && ch != '\r' {
            continue;
        }
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(ch),
        }
    }
    out
}

fn push_opt_tag(buf: &mut String, tag: &str, value: Option<&str>) {
    if let Some(v) = value.map(str::trim).filter(|s| !s.is_empty()) {
        let _ = writeln!(buf, "  <{tag}>{}</{tag}>", xml_escape(v));
    }
}

#[derive(Debug, Clone, Default)]
pub struct MovieNfo {
    pub title: String,
    pub original_title: Option<String>,
    pub year: Option<u16>,
    pub imdb_id: Option<String>,
    pub tmdb_id: Option<String>,
    pub plot: Option<String>,
    pub rating: Option<f32>,
    pub runtime_minutes: Option<u32>,
    pub genres: Vec<String>,
}

#[derive(Debug, Clone, Default)]
pub struct TvShowNfo {
    pub title: String,
    pub year: Option<u16>,
    pub imdb_id: Option<String>,
    pub tmdb_id: Option<String>,
    pub plot: Option<String>,
    pub rating: Option<f32>,
    pub genres: Vec<String>,
}

#[derive(Debug, Clone, Default)]
pub struct EpisodeNfo {
    pub title: String,
    pub show_title: Option<String>,
    pub season: u32,
    pub episode: u32,
    pub aired: Option<String>,
    pub plot: Option<String>,
    pub imdb_id: Option<String>,
}

pub fn emit_movie_nfo(m: &MovieNfo) -> String {
    let mut buf = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>\n<movie>\n");
    let _ = writeln!(buf, "  <title>{}</title>", xml_escape(&m.title));
    push_opt_tag(&mut buf, "originaltitle", m.original_title.as_deref());
    if let Some(year) = m.year {
        let _ = writeln!(buf, "  <year>{year}</year>");
    }
    if let Some(rating) = m.rating {
        let _ = writeln!(buf, "  <rating>{rating:.1}</rating>");
    }
    if let Some(runtime) = m.runtime_minutes {
        let _ = writeln!(buf, "  <runtime>{runtime}</runtime>");
    }
    push_opt_tag(&mut buf, "plot", m.plot.as_deref());
    if let Some(imdb) = m.imdb_id.as_deref().filter(|s| !s.is_empty()) {
        let esc = xml_escape(imdb);
        let _ = writeln!(buf, "  <id>{esc}</id>");
        let _ = writeln!(buf, "  <uniqueid type=\"imdb\" default=\"true\">{esc}</uniqueid>");
    }
    if let Some(tmdb) = m.tmdb_id.as_deref().filter(|s| !s.is_empty()) {
        let _ = writeln!(buf, "  <uniqueid type=\"tmdb\">{}</uniqueid>", xml_escape(tmdb));
    }
    for genre in &m.genres {
        push_opt_tag(&mut buf, "genre", Some(genre));
    }
    buf.push_str("</movie>\n");
    buf
}

pub fn emit_tvshow_nfo(s: &TvShowNfo) -> String {
    let mut buf = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>\n<tvshow>\n");
    let _ = writeln!(buf, "  <title>{}</title>", xml_escape(&s.title));
    if let Some(year) = s.year {
        let _ = writeln!(buf, "  <year>{year}</year>");
    }
    if let Some(rating) = s.rating {
        let _ = writeln!(buf, "  <rating>{rating:.1}</rating>");
    }
    push_opt_tag(&mut buf, "plot", s.plot.as_deref());
    if let Some(imdb) = s.imdb_id.as_deref().filter(|s| !s.is_empty()) {
        let _ = writeln!(
            buf,
            "  <uniqueid type=\"imdb\" default=\"true\">{}</uniqueid>",
            xml_escape(imdb)
        );
    }
    if let Some(tmdb) = s.tmdb_id.as_deref().filter(|s| !s.is_empty()) {
        let _ = writeln!(buf, "  <uniqueid type=\"tmdb\">{}</uniqueid>", xml_escape(tmdb));
    }
    for genre in &s.genres {
        push_opt_tag(&mut buf, "genre", Some(genre));
    }
    buf.push_str("</tvshow>\n");
    buf
}

pub fn emit_episode_nfo(e: &EpisodeNfo) -> String {
    let mut buf =
        String::from("<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>\n<episodedetails>\n");
    let _ = writeln!(buf, "  <title>{}</title>", xml_escape(&e.title));
    push_opt_tag(&mut buf, "showtitle", e.show_title.as_deref());
    let _ = writeln!(buf, "  <season>{}</season>", e.season);
    let _ = writeln!(buf, "  <episode>{}</episode>", e.episode);
    push_opt_tag(&mut buf, "aired", e.aired.as_deref());
    push_opt_tag(&mut buf, "plot", e.plot.as_deref());
    if let Some(imdb) = e.imdb_id.as_deref().filter(|s| !s.is_empty()) {
        let _ = writeln!(
            buf,
            "  <uniqueid type=\"imdb\" default=\"true\">{}</uniqueid>",
            xml_escape(imdb)
        );
    }
    buf.push_str("</episodedetails>\n");
    buf
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_xml_special_chars_and_control_bytes() {
        let movie = MovieNfo {
            title: "Tom & Jerry <\"Special\"> 'Cut'\u{0007}".into(),
            year: Some(2026),
            imdb_id: Some("tt1234567".into()),
            plot: Some("A < B & C > D".into()),
            genres: vec!["Comedy & Family".into()],
            ..Default::default()
        };
        let xml = emit_movie_nfo(&movie);
        assert!(xml.contains("encoding=\"UTF-8\""));
        assert!(xml.contains("<title>Tom &amp; Jerry &lt;&quot;Special&quot;&gt; &apos;Cut&apos;</title>"));
        assert!(!xml.contains('\u{0007}'));
        assert!(xml.contains("<genre>Comedy &amp; Family</genre>"));
        assert!(xml.contains("</movie>"));
    }

    #[test]
    fn emits_tvshow_and_episode_root_tags() {
        let tv = emit_tvshow_nfo(&TvShowNfo {
            title: "Show & Tell".into(),
            ..Default::default()
        });
        assert!(tv.contains("<tvshow>") && tv.contains("</tvshow>"));
        assert!(tv.contains("Show &amp; Tell"));

        let ep = emit_episode_nfo(&EpisodeNfo {
            title: "Pilot <1>".into(),
            show_title: Some("Show & Tell".into()),
            season: 1,
            episode: 1,
            ..Default::default()
        });
        assert!(ep.contains("<episodedetails>") && ep.contains("</episodedetails>"));
        assert!(ep.contains("<season>1</season>"));
        assert!(ep.contains("<episode>1</episode>"));
        assert!(ep.contains("Pilot &lt;1&gt;"));
    }
}
