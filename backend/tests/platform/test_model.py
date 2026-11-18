import pytest
from strands.models import Model
from strands.models.anthropic import AnthropicModel
from strands.models.bedrock import BedrockModel

from app.config import Settings
from app.platform.model import ModelFactory, RedisStreamingModel
from app.platform.streaming import RunEventPublisher


class TestModelFactory:
    @pytest.mark.parametrize(
        ["settings", "expected_inner", "expected_model_id"],
        [
            pytest.param(
                Settings(
                    _env_file=None,
                    llm_provider="bedrock",
                    bedrock_model_id="global.anthropic.claude-sonnet-5-5",
                    aws_region="us-east-1",
                ),
                BedrockModel,
                "global.anthropic.claude-sonnet-5-5",
                id="case1: bedrock",
            ),
            pytest.param(
                Settings(
                    _env_file=None,
                    llm_provider="anthropic",
                    anthropic_api_key="sk-ant-test",
                    anthropic_model_id="claude-sonnet-5-5",
                ),
                AnthropicModel,
                "claude-sonnet-5-5",
                id="case2: anthropic",
            ),
        ],
    )
    def test_create_selects_provider(
        self,
        mocker,  # noqa: ANN001
        settings: Settings,
        expected_inner: type[Model],
        expected_model_id: str,
    ) -> None:
        mocker.patch.object(RunEventPublisher, "__init__", return_value=None)

        factory = ModelFactory(settings)
        model = factory.create()

        assert isinstance(model, RedisStreamingModel)
        assert isinstance(model.inner, expected_inner)
        assert model.inner.get_config()["model_id"] == expected_model_id
        assert factory.model_id == expected_model_id

    @pytest.mark.parametrize(
        ["settings", "expected_error"],
        [
            pytest.param(
                Settings(_env_file=None, llm_provider="bedrock", bedrock_model_id="anthropic.claude-sonnet-5-5"),
                "Global inference profile",
                id="case1: bedrock regional id is rejected",
            ),
            pytest.param(
                Settings(_env_file=None, llm_provider="anthropic", anthropic_model_id="claude-sonnet-5-5"),
                "ANTHROPIC_API_KEY",
                id="case2: anthropic without key",
            ),
            pytest.param(
                # bedrock 用の設定が正しくても、anthropic 選択時は anthropic の設定が必須
                Settings(
                    _env_file=None,
                    llm_provider="anthropic",
                    bedrock_model_id="global.anthropic.claude-sonnet-5-5",
                    anthropic_api_key="sk-ant-test",
                ),
                "ANTHROPIC_MODEL_ID",
                id="case3: anthropic without model id",
            ),
        ],
    )
    def test_invalid_settings_fail_fast(self, settings: Settings, expected_error: str) -> None:
        with pytest.raises(RuntimeError, match=expected_error):
            ModelFactory(settings)
