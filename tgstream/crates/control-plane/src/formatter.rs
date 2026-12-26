//! AIOStreams-compatible stream formatter with 7 built-in presets and a
//! fuel- and length-limited `minijinja` custom template evaluator.

use minijinja::{Environment, ErrorKind};
use serde::Serialize;
use thiserror::Error;

/// Maximum rendered output length in UTF-8 bytes (matches `stream_formatter.py`).
pub const MAX_LEN: usize = 8000;

/// Maximum `minijinja` instruction fuel per render.
pub const MAX_FUEL: u64 = 50_000;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum FormatError {
    #[error("unknown preset: {0}")]
    UnknownPreset(String),
    #[error("template fuel limit ({MAX_FUEL}) exceeded")]
    FuelExhausted,
    #[error("template render error: {0}")]
    RenderError(String),
    #[error("rendered output exceeded maximum length of {MAX_LEN} bytes")]
    OutputTooLong,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PresetName {
    Default,
    Compact,
    Tamtaro,
    Torrentio,
    Prisma,
    Detailed,
    Minimal,
}

impl PresetName {
    pub const ALL: [PresetName; 7] = [
        PresetName::Default,
        PresetName::Compact,
        PresetName::Tamtaro,
        PresetName::Torrentio,
        PresetName::Prisma,
        PresetName::Detailed,
        PresetName::Minimal,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            PresetName::Default => "default",
            PresetName::Compact => "compact",
            PresetName::Tamtaro => "tamtaro",
            PresetName::Torrentio => "torrentio",
            PresetName::Prisma => "prisma",
            PresetName::Detailed => "detailed",
            PresetName::Minimal => "minimal",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        match name.trim().to_ascii_lowercase().as_str() {
            "default" => Some(PresetName::Default),
            "compact" => Some(PresetName::Compact),
            "tamtaro" => Some(PresetName::Tamtaro),
            "torrentio" => Some(PresetName::Torrentio),
            "prisma" => Some(PresetName::Prisma),
            "detailed" => Some(PresetName::Detailed),
            "minimal" => Some(PresetName::Minimal),
            _ => None,
        }
    }

    /// Return the built-in `minijinja` template string for this preset.
    pub fn template(self) -> &'static str {
        match self {
            PresetName::Default => {
                "{{ addon }} {{ resolution }}\n{{ title }} {{ quality }} {{ size }}"
            }
            PresetName::Compact => {
                "{{ addon }} | {{ resolution }} | {{ quality }} | {{ size }}"
            }
            PresetName::Tamtaro => {
                "{{ resolution }} {{ quality }}\n{{ title }}\n{{ codec }} {{ audio }} | {{ size }} | {{ addon }}"
            }
            PresetName::Torrentio => {
                "{{ addon }} {{ resolution }}\n{{ filename }}\n{{ size }} {{ languages }}"
            }
            PresetName::Prisma => {
                "{{ resolution }} • {{ quality }}\n{{ title }} ({{ year }})\n{{ codec }} {{ audio }} | {{ size }} | {{ addon }}"
            }
            PresetName::Detailed => {
                "{{ addon }} {{ resolution }} {{ quality }}\n{{ title }} ({{ year }})\nFile: {{ filename }}\nCodec: {{ codec }} | Audio: {{ audio }} | Size: {{ size }} | Lang: {{ languages }}"
            }
            PresetName::Minimal => "{{ resolution }} {{ size }}",
        }
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct StreamContext {
    pub addon: String,
    pub title: String,
    pub filename: String,
    pub year: String,
    pub resolution: String,
    pub quality: String,
    pub codec: String,
    pub audio: String,
    pub size: String,
    pub languages: String,
}

/// Evaluate a custom `minijinja` template with `fuel = MAX_FUEL` and enforce
/// `output.len() <= MAX_LEN`.
pub fn render_custom<C: Serialize>(template: &str, ctx: &C) -> Result<String, FormatError> {
    let mut env = Environment::new();
    env.set_fuel(Some(MAX_FUEL));
    let tmpl = env
        .template_from_str(template)
        .map_err(|e| FormatError::RenderError(e.to_string()))?;
    let rendered = tmpl.render(ctx).map_err(|e| {
        if e.kind() == ErrorKind::OutOfFuel {
            FormatError::FuelExhausted
        } else {
            FormatError::RenderError(e.to_string())
        }
    })?;
    if rendered.len() > MAX_LEN {
        return Err(FormatError::OutputTooLong);
    }
    Ok(rendered)
}

/// Render using one of the 7 named AIOStreams presets.
pub fn render_preset(preset: PresetName, ctx: &StreamContext) -> Result<String, FormatError> {
    render_custom(preset.template(), ctx)
}

/// Render using a preset name string.
pub fn render_preset_by_name(name: &str, ctx: &StreamContext) -> Result<String, FormatError> {
    let preset =
        PresetName::parse(name).ok_or_else(|| FormatError::UnknownPreset(name.to_string()))?;
    render_preset(preset, ctx)
}

/// Safely truncate a string to at most `max_bytes` on a UTF-8 char boundary.
pub fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_ctx() -> StreamContext {
        StreamContext {
            addon: "TGStream".to_string(),
            title: "Example Movie".to_string(),
            filename: "Example.Movie.2026.2160p.WEB-DL.mkv".to_string(),
            year: "2026".to_string(),
            resolution: "2160p".to_string(),
            quality: "WEB-DL".to_string(),
            codec: "HEVC".to_string(),
            audio: "Atmos".to_string(),
            size: "8.2 GB".to_string(),
            languages: "EN".to_string(),
        }
    }

    #[test]
    fn all_seven_presets_render() {
        let expected = [
            "default",
            "compact",
            "tamtaro",
            "torrentio",
            "prisma",
            "detailed",
            "minimal",
        ];
        assert_eq!(PresetName::ALL.len(), 7);
        let ctx = sample_ctx();
        for name in expected {
            let out = render_preset_by_name(name, &ctx).unwrap();
            assert!(!out.is_empty(), "preset {name} produced empty output");
            assert!(out.len() <= MAX_LEN);
        }
        assert!(matches!(
            render_preset_by_name("nonexistent", &ctx),
            Err(FormatError::UnknownPreset(_))
        ));
    }

    #[test]
    fn minijinja_enforces_fuel_limit() {
        let tmpl = "{% for i in range(100000) %}x{% endfor %}";
        let err = render_custom(tmpl, &sample_ctx()).unwrap_err();
        assert_eq!(err, FormatError::FuelExhausted);
    }

    #[test]
    fn minijinja_enforces_max_len() {
        let tmpl = "{{ payload }}";
        #[derive(Serialize)]
        struct Big {
            payload: String,
        }
        let err = render_custom(
            tmpl,
            &Big {
                payload: "a".repeat(MAX_LEN + 1),
            },
        )
        .unwrap_err();
        assert_eq!(err, FormatError::OutputTooLong);
    }
}
