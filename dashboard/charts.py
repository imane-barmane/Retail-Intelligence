def style_chart(fig, height=380):

    fig.update_layout(
        template="plotly_white",
        paper_bgcolor="#FFFFFF",
        plot_bgcolor="#FFFFFF",

        font=dict(
            family="Arial",
            size=13,
            color="#475569"
        ),

        colorway=[
            "#2563EB",
            "#10B981",
            "#F59E0B",
            "#7C3AED",
            "#EF4444"
        ],

        height=height,

        margin=dict(
            l=25,
            r=25,
            t=45,
            b=25
        ),

        hoverlabel=dict(
            bgcolor="#0F172A",
            font_color="#FFFFFF"
        ),

        legend=dict(
            orientation="h",
            y=-0.15
        )
    )

    fig.update_xaxes(
        showgrid=False,
        showline=False
    )

    fig.update_yaxes(
        gridcolor="#E2E8F0",
        zeroline=False
    )

    return fig