# 2026.11.29  18.00
import dash
from dash import html, callback, Input, Output, State, MATCH, ALL, ctx, no_update
import dash_bootstrap_components as dbc
from model_pages.models import MODELS_BY_SLUG

dash.register_page(__name__, path_template="/model/<model_slug>", name="Model Profile")


def layout(model_slug=None, **kwargs):
    model = MODELS_BY_SLUG.get(model_slug)

    if model is None:
        return dbc.Container(
            [
                html.H3("Model not found", className="text-light text-center mt-5"),
            ],
            className="py-3",
        )

    if model["photos"]:
        thumbnails = [
            dbc.Col(
                html.Img(
                    src=photo,
                    id={"type": "model-thumb", "model": model_slug, "index": i},
                    n_clicks=0,
                    style={
                        "width": "100%",
                        "aspectRatio": "3 / 4",
                        "objectFit": "cover",
                        "objectPosition": "top",
                        "borderRadius": "12px",
                        "cursor": "pointer",
                        "border": "1px solid rgba(255, 255, 255, 0.12)",
                        "boxShadow": "0 14px 28px rgba(0, 0, 0, 0.65)",
                    },
                ),
                xs=6,
                sm=4,
                md=2,
                className="mb-3",
            )
            for i, photo in enumerate(model["photos"])
        ]
    else:
        thumbnails = [
            dbc.Col(
                html.P("No photos uploaded yet", className="text-muted text-center py-5"),
                width=12,
            )
        ]

    # --- LOCKED VIP FILMSTRIP (Uses .filmstrip-effect & .filmstrip-item from style.css) ---
    locked_cards = None
    if model.get("video_thumbs"):
        locked_cards = html.Div(
            [
                html.Div(
                    [
                        html.I(className="fa-solid fa-fire text-warning me-2"),
                        html.Span(
                            "PRIVATE & UNCENSORED DROPS (VIP ONLY)",
                            className="text-uppercase fw-bold small",
                            style={"letterSpacing": "1px", "color": "#cbd5e1"},
                        ),
                    ],
                    className="text-center mb-3",
                ),
                html.Div(
                    [
                        html.A(
                            [
                                html.Img(
                                    src=vid,
                                    style={
                                        "width": "100%",
                                        "height": "100%",
                                        "objectFit": "cover",
                                        "objectPosition": "top",
                                        "filter": "blur(9px) brightness(0.65)",
                                        "transform": "scale(1.12)",
                                        "display": "block",
                                    },
                                ),
                                html.Div(
                                    [
                                        html.Div(
                                            html.I(
                                                className="fa-solid fa-lock",
                                                style={"fontSize": "18px", "color": "#ffffff"},
                                            ),
                                            style={
                                                "width": "44px",
                                                "height": "44px",
                                                "borderRadius": "50%",
                                                "backgroundColor": "rgba(255, 46, 126, 0.9)",
                                                "display": "flex",
                                                "alignItems": "center",
                                                "justifyContent": "center",
                                                "margin": "0 auto 8px auto",
                                                "boxShadow": "0 4px 15px rgba(255, 46, 126, 0.5)",
                                            },
                                        ),
                                        html.Span(
                                            "Unlock VIP",
                                            className="fw-bold text-white d-block",
                                            style={"fontSize": "13px", "letterSpacing": "0.5px"},
                                        ),
                                        html.Span(
                                            "Exclusive Video",
                                            style={"fontSize": "11px", "color": "#cbd5e1"},
                                        ),
                                    ],
                                    style={
                                        "position": "absolute",
                                        "top": "50%",
                                        "left": "50%",
                                        "transform": "translate(-50%, -50%)",
                                        "textAlign": "center",
                                        "width": "90%",
                                        "pointerEvents": "none",
                                    },
                                ),
                            ],
                            href=model["fanvue"],
                            target="_blank",
                            rel="noopener noreferrer",
                            className="filmstrip-item",
                            style={
                                "position": "relative",
                                "display": "inline-block",
                                "width": "165px",
                                "height": "220px",
                                "overflow": "hidden",
                                "borderRadius": "8px",
                                "border": "1px solid rgba(255, 46, 126, 0.45)",
                                "boxShadow": "0 10px 20px rgba(0, 0, 0, 0.6)",
                                "cursor": "pointer",
                                "textDecoration": "none",
                            },
                        )
                        for vid in model["video_thumbs"]
                    ],
                    className="d-flex justify-content-center gap-3 flex-wrap filmstrip-effect",
                ),
            ]
        )

    return dbc.Container(
        [
            # --- HERO HEADER & PRIMARY CTA ---
            html.Div(
                [
                    html.Span(
                        "PRIVATE CREATOR PAGE",
                        className="badge rounded-pill mb-2",
                        style={
                            "backgroundColor": "rgba(255, 46, 126, 0.15)",
                            "color": "#ff4d94",
                            "border": "1px solid rgba(255, 46, 126, 0.4)",
                            "fontSize": "11px",
                            "letterSpacing": "1px",
                            "padding": "6px 12px",
                        },
                    ),
                    html.H1(
                        model["name"],
                        className="text-light fw-bold mb-1 name-header",
                        style={"fontSize": "2.2rem"},
                    ),
                    html.P(
                        "Exclusive uncut photos, private videos & daily VIP messages",
                        className="mb-4 mx-auto",
                        style={"color": "#94a3b8", "maxWidth": "460px", "fontSize": "15px"},
                    ),
                    html.Div(
                        html.A(
                            [
                                html.I(className="fa-solid fa-lock-open me-2"),
                                f"Unlock {model['name']}'s VIP Fanvue",
                                html.I(className="fa-solid fa-arrow-right ms-2"),
                            ],
                            href=model["fanvue"],
                            id="fanvue-link-btn",
                            target="_blank",
                            rel="noopener noreferrer",
                            className="btn btn-lg fw-bold text-white",
                            style={
                                "width": "100%",
                                "maxWidth": "440px",
                                "padding": "15px 24px",
                                "borderRadius": "14px",
                                "background": "linear-gradient(135deg, #ff2e7e 0%, #ff5e3a 100%)",
                                "border": "none",
                                "boxShadow": "0 10px 25px rgba(255, 46, 126, 0.45)",
                                "fontSize": "17px",
                            },
                        ),
                        className="text-center px-2",
                    ),
                    html.P(
                        "Free to follow • Instant access to private gallery",
                        className="mt-2 mb-0 small",
                        style={"color": "#64748b"},
                    ),
                ],
                className="text-center pt-4 pb-4",
            ),

            # --- LOCKED CONTENT FILMSTRIP ---
            locked_cards,

            # --- FREE PREVIEW GALLERY ---
            html.Div(
                html.Span(
                    "FREE PUBLIC PREVIEW",
                    className="text-uppercase fw-bold small",
                    style={"letterSpacing": "1px", "color": "#64748b"},
                ),
                className="text-center mb-3",
            ),
            dbc.Row(thumbnails, className="g-3 justify-content-center"),

            # --- PHOTO MODAL WITH DIRECT CONVERSION CTA ---
            dbc.Modal(
                [
                    dbc.ModalHeader(dbc.ModalTitle(model["name"]), close_button=True),
                    dbc.ModalBody(
                        [
                            html.Img(
                                id={"type": "model-modal-img", "model": model_slug},
                                style={
                                    "width": "100%",
                                    "maxHeight": "75vh",
                                    "objectFit": "contain",
                                    "borderRadius": "10px",
                                },
                            ),
                            html.Hr(),
                            html.Div(
                                [
                                    html.I(className="fa-solid fa-heart text-danger me-2"),
                                    html.Span("12.5K Likes", className="fw-bold"),
                                ],
                                className="mb-2",
                            ),
                            html.Div(
                                [
                                    html.Strong(model["name"], className="text-info me-2"),
                                    html.Span(id={"type": "model-modal-caption", "model": model_slug}),
                                ],
                                className="mb-3",
                            ),
                            html.Div(
                                [
                                    dbc.Badge("#lifestyle", color="secondary", className="me-1"),
                                    dbc.Badge("#travel", color="secondary", className="me-1"),
                                    dbc.Badge("#vip", color="danger"),
                                ],
                                className="mb-3",
                            ),
                            html.A(
                                [
                                    html.I(className="fa-solid fa-lock-open me-2"),
                                    "See Uncensored & Full Sets on Fanvue →",
                                ],
                                href=model["fanvue"],
                                target="_blank",
                                rel="noopener noreferrer",
                                className="btn w-100 fw-bold text-white",
                                style={
                                    "background": "linear-gradient(135deg, #ff2e7e 0%, #ff5e3a 100%)",
                                    "border": "none",
                                    "padding": "12px",
                                    "borderRadius": "10px",
                                },
                            ),
                        ]
                    ),
                ],
                id={"type": "model-modal", "model": model_slug},
                size="lg",
                is_open=False,
                centered=True,
            ),
        ],
        fluid=True,
        className="px-3 py-2",
    )


@callback(
    Output({"type": "model-modal", "model": MATCH}, "is_open"),
    Output({"type": "model-modal-img", "model": MATCH}, "src"),
    Output({"type": "model-modal-caption", "model": MATCH}, "children"),
    Input({"type": "model-thumb", "model": MATCH, "index": ALL}, "n_clicks"),
    State({"type": "model-thumb", "model": MATCH, "index": ALL}, "id"),
    prevent_initial_call=True,
)
def open_photo_modal(n_clicks_list, thumb_ids):
    triggered = ctx.triggered_id
    if not triggered or not any(n_clicks_list):
        return no_update, no_update, no_update

    model_slug = triggered["model"]
    index = triggered["index"]
    model = MODELS_BY_SLUG[model_slug]
    photo = model["photos"][index]
    caption = model.get("caption", "Enjoying another beautiful day and creating unforgettable memories.")

    return True, photo, caption
