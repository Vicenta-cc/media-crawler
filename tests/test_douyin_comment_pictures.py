from store.douyin import _extract_comment_image_list


def test_preserve_one_usable_url_per_picture_including_single_candidate():
    def image(*urls):
        return {"origin_url": {"url_list": list(urls)}}

    assert _extract_comment_image_list({"image_list": [
        image("https://cdn.example/single"),
        image("https://cdn.example/a", "https://cdn.example/preferred"),
        image("https://cdn.example/fallback", ""),
        image(None, "", "https://cdn.example/third"),
        image(), {"origin_url": None}, None, image("javascript:void(0)"),
        image("https://", "https://["),
    ]}) == [
        "https://cdn.example/single",
        "https://cdn.example/preferred",
        "https://cdn.example/fallback",
        "https://cdn.example/third",
    ]
