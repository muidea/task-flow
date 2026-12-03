use axum::{
    http::{StatusCode, Uri, header},
    response::{IntoResponse, Response},
};

const INDEX_HTML: &[u8] = include_bytes!("../../../frontend/index.html");
const API_JS: &[u8] = include_bytes!("../../../frontend/src/api.js");
const APP_JS: &[u8] = include_bytes!("../../../frontend/src/app.js");
const STYLES_CSS: &[u8] = include_bytes!("../../../frontend/src/styles.css");
const TAILWIND_JS: &[u8] = include_bytes!("../../../frontend/vendor/tailwindcss.js");
const CHART_JS: &[u8] = include_bytes!("../../../frontend/vendor/chart.umd.min.js");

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
        "/favicon.ico" => StatusCode::NO_CONTENT.into_response(),
        _ => (StatusCode::NOT_FOUND, "not found").into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::serve_embedded;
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
            ("/favicon.ico", StatusCode::NO_CONTENT, None),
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
    }
}
