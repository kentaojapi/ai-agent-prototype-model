import pytest

from app.config import Settings


class TestSettings:
    @pytest.mark.parametrize(
        ["model_id", "region", "expected_error"],
        [
            pytest.param("global.anthropic.claude-sonnet-5-5", "us-east-1", None, id="case1: global profile"),
            pytest.param("us.anthropic.claude-sonnet-5-5", "us-east-1", "Global inference profile", id="case2: geo"),
            pytest.param("anthropic.claude-sonnet-5-5", "us-east-1", "Global inference profile", id="case3: regional"),
            pytest.param(None, "us-east-1", "BEDROCK_MODEL_ID is not set", id="case4: missing"),
            pytest.param("global.anthropic.claude-sonnet-5-5", "ap-northeast-1", "us-east-1", id="case5: region"),
        ],
    )
    def test_require_bedrock(self, model_id: str | None, region: str, expected_error: str | None) -> None:
        settings = Settings(_env_file=None, bedrock_model_id=model_id, aws_region=region)
        if expected_error is None:
            assert settings.require_bedrock() == (model_id, region)
        else:
            with pytest.raises(RuntimeError, match=expected_error):
                settings.require_bedrock()


class TestSettingsAnthropic:
    @pytest.mark.parametrize(
        ["api_key", "model_id", "expected_error"],
        [
            pytest.param("sk-ant-x", "claude-sonnet-5-5", None, id="case1: valid"),
            pytest.param(None, "claude-sonnet-5-5", "ANTHROPIC_API_KEY", id="case2: missing key"),
            pytest.param("", "claude-sonnet-5-5", "ANTHROPIC_API_KEY", id="case3: empty key"),
            pytest.param("sk-ant-x", None, "ANTHROPIC_MODEL_ID", id="case4: missing model"),
        ],
    )
    def test_require_anthropic(self, api_key: str | None, model_id: str | None, expected_error: str | None) -> None:
        settings = Settings(
            _env_file=None, llm_provider="anthropic", anthropic_api_key=api_key, anthropic_model_id=model_id
        )
        if expected_error is None:
            assert settings.require_anthropic() == (api_key, model_id)
        else:
            with pytest.raises(RuntimeError, match=expected_error):
                settings.require_anthropic()

    @pytest.mark.parametrize(
        ["settings", "expected"],
        [
            pytest.param(
                Settings(_env_file=None, llm_provider="bedrock", bedrock_model_id="global.x", aws_region="us-east-1"),
                ("global.x", "us-east-1"),
                id="case1: bedrock",
            ),
            pytest.param(
                Settings(_env_file=None, llm_provider="anthropic", anthropic_model_id="claude-sonnet-5-5"),
                ("claude-sonnet-5-5", "anthropic-api"),
                id="case2: anthropic",
            ),
        ],
    )
    def test_usage_model_info(self, settings: Settings, expected: tuple[str, str]) -> None:
        assert settings.usage_model_info() == expected

    def test_default_provider_is_bedrock(self) -> None:
        assert Settings(_env_file=None).llm_provider == "bedrock"

    def test_invalid_provider_is_rejected(self) -> None:
        with pytest.raises(ValueError):
            Settings(_env_file=None, llm_provider="openai")
