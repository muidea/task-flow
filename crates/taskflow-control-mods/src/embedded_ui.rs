use axum::{
    http::{StatusCode, Uri, header},
    response::{IntoResponse, Response},
};

const INDEX_HTML: &[u8] = include_bytes!("../../../frontend/index.html");
const API_JS: &[u8] = include_bytes!("../../../frontend/src/api.js");
const DRAFTS_JS: &[u8] = include_bytes!("../../../frontend/src/drafts.js");
const APP_JS: &[u8] = include_bytes!("../../../frontend/src/app.js");
const STYLES_CSS: &[u8] = include_bytes!("../../../frontend/src/styles.css");
const TAILWIND_JS: &[u8] = include_bytes!("../../../frontend/vendor/tailwindcss.js");
const CHART_JS: &[u8] = include_bytes!("../../../frontend/vendor/chart.umd.min.js");
const MERMAID_JS: &[u8] = include_bytes!("../../../frontend/vendor/mermaid.min.js");
const FAVICON_SVG: &[u8] = include_bytes!("../../../frontend/favicon.svg");
const FAVICON_ICO: &[u8] = include_bytes!("../../../frontend/favicon.ico");
const APPLE_TOUCH_ICON_PNG: &[u8] = include_bytes!("../../../frontend/apple-touch-icon.png");

fn static_response(
    bytes: &'static [u8],
    content_type: &'static str,
    cache_control: &'static str,
) -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, content_type),
            (header::CACHE_CONTROL, cache_control),
        ],
        bytes,
    )
        .into_response()
}

/// Serves the compiled-in offline Web Console assets when no external `frontend_dir` overrides it.
pub async fn serve_embedded(uri: Uri) -> Response {
    let path = uri.path();
    match path {
        "/" | "/index.html" => static_response(INDEX_HTML, "text/html; charset=utf-8", "no-cache"),
        "/src/api.js" => {
            static_response(API_JS, "application/javascript; charset=utf-8", "no-cache")
        }
        "/src/drafts.js" => static_response(
            DRAFTS_JS,
            "application/javascript; charset=utf-8",
            "no-cache",
        ),
        "/src/app.js" => {
            static_response(APP_JS, "application/javascript; charset=utf-8", "no-cache")
        }
        "/src/styles.css" => static_response(STYLES_CSS, "text/css; charset=utf-8", "no-cache"),
        "/vendor/tailwindcss.js" => static_response(
            TAILWIND_JS,
            "application/javascript; charset=utf-8",
            "public, max-age=31536000, immutable",
        ),
        "/vendor/chart.umd.min.js" => static_response(
            CHART_JS,
            "application/javascript; charset=utf-8",
            "public, max-age=31536000, immutable",
        ),
        "/vendor/mermaid.min.js" => static_response(
            MERMAID_JS,
            "application/javascript; charset=utf-8",
            "public, max-age=31536000, immutable",
        ),
        "/favicon.svg" => static_response(FAVICON_SVG, "image/svg+xml", "public, max-age=86400"),
        "/favicon.ico" => static_response(FAVICON_ICO, "image/x-icon", "public, max-age=86400"),
        "/apple-touch-icon.png" => {
            static_response(APPLE_TOUCH_ICON_PNG, "image/png", "public, max-age=86400")
        }
        _ => (StatusCode::NOT_FOUND, "not found").into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::serve_embedded;
    use axum::body::to_bytes;
    use axum::http::{StatusCode, Uri, header};

    #[tokio::test]
    async fn embedded_assets_serve_expected_statuses_and_types() {
        let cases = [
            ("/", StatusCode::OK, Some("text/html; charset=utf-8")),
            (
                "/index.html",
                StatusCode::OK,
                Some("text/html; charset=utf-8"),
            ),
            (
                "/src/api.js",
                StatusCode::OK,
                Some("application/javascript; charset=utf-8"),
            ),
            (
                "/src/drafts.js",
                StatusCode::OK,
                Some("application/javascript; charset=utf-8"),
            ),
            (
                "/src/app.js",
                StatusCode::OK,
                Some("application/javascript; charset=utf-8"),
            ),
            (
                "/src/styles.css",
                StatusCode::OK,
                Some("text/css; charset=utf-8"),
            ),
            (
                "/vendor/tailwindcss.js",
                StatusCode::OK,
                Some("application/javascript; charset=utf-8"),
            ),
            (
                "/vendor/chart.umd.min.js",
                StatusCode::OK,
                Some("application/javascript; charset=utf-8"),
            ),
            (
                "/vendor/mermaid.min.js",
                StatusCode::OK,
                Some("application/javascript; charset=utf-8"),
            ),
            ("/favicon.svg", StatusCode::OK, Some("image/svg+xml")),
            ("/favicon.ico", StatusCode::OK, Some("image/x-icon")),
            ("/apple-touch-icon.png", StatusCode::OK, Some("image/png")),
            ("/api/v1/does-not-exist", StatusCode::NOT_FOUND, None),
        ];

        for (path, expected_status, expected_ct) in cases {
            let uri: Uri = path.parse().expect("valid uri");
            let resp = serve_embedded(uri).await;
            assert_eq!(resp.status(), expected_status, "path={path}");
            if let Some(ct) = expected_ct {
                assert_eq!(
                    resp.headers()
                        .get(header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok()),
                    Some(ct),
                    "path={path}"
                );
            }
        }

        let svg = to_bytes(
            serve_embedded("/favicon.svg".parse().unwrap())
                .await
                .into_body(),
            usize::MAX,
        )
        .await
        .expect("svg bytes");
        assert!(std::str::from_utf8(&svg).unwrap().starts_with("<svg"));

        let ico = to_bytes(
            serve_embedded("/favicon.ico".parse().unwrap())
                .await
                .into_body(),
            usize::MAX,
        )
        .await
        .expect("ico bytes");
        assert!(ico.starts_with(&[0, 0, 1, 0]));

        let png = to_bytes(
            serve_embedded("/apple-touch-icon.png".parse().unwrap())
                .await
                .into_body(),
            usize::MAX,
        )
        .await
        .expect("png bytes");
        assert!(png.starts_with(b"\x89PNG"));

        let mermaid = to_bytes(
            serve_embedded("/vendor/mermaid.min.js".parse().unwrap())
                .await
                .into_body(),
            usize::MAX,
        )
        .await
        .expect("mermaid bytes");
        assert!(!mermaid.is_empty());
        let mermaid_text = std::str::from_utf8(&mermaid).expect("mermaid utf-8");
        assert!(mermaid_text.contains("mermaid"));
    }
}
