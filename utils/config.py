"""
Configuration management for AIP
CAT-441
"""
from typing import List

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Application settings."""
    
    # Database
    database_url: str = Field(
        default="postgresql://aip:aip@localhost:5432/aip",
        description="PostgreSQL connection URL"
    )
    # GitHub
    github_token: str = Field(
        default="",
        description="GitHub personal access token"
    )
    
    # Elastic APM
    elastic_apm_url: str = Field(
        default="",
        description="Elastic APM Kibana base URL"
    )
    apm_username: str = Field(
        default="",
        description="Elastic APM username for basic auth"
    )
    apm_password: str = Field(
        default="",
        description="Elastic APM password for basic auth"
    )
    
    # AI provider selection — "openai" or "groq"
    # Embeddings always use OpenAI regardless of this flag (Groq has no embeddings endpoint).
    ai_provider: str = Field(
        default="groq",
        description='Active AI provider for chat completions: "openai" or "groq"',
    )

    # OpenAI
    openai_api_key: str = Field(
        default="",
        description="OpenAI API key",
    )
    openai_model: str = Field(
        default="",
        description="OpenAI chat model to use",
    )

    # Groq
    groq_api_key: str = Field(
        default="",
        description="Groq API key (required when ai_provider=groq)",
    )
    groq_model: str = Field(
        default="meta-llama/llama-4-scout-17b-16e-instruct",
        description="Groq chat model to use (e.g. llama-3.3-70b-versatile, llama3-8b-8192)",
    )
    
    # Application
    allowed_origins: List[str] = Field(
        default=["*"],
        description="CORS allowed origins"
    )
    
    # Processing
    max_concurrent_ast_parsing: int = Field(
        default=10,
        description="Maximum concurrent AST parsing operations"
    )
    max_concurrent_embeddings: int = Field(
        default=5,
        description="Maximum concurrent embedding operations"
    )
    max_concurrent_ai_summaries: int = Field(
        default=3,
        description="Maximum concurrent AI summary operations"
    )
    
    # Caching
    repo_cache_dir: str = Field(
        default="/tmp/aip_repos",
        description="Directory to cache cloned repositories"
    )
    
    # Runtime analysis
    runtime_window_hours: int = Field(
        default=24,
        description="Runtime analysis window in hours"
    )
    
    @field_validator("openai_api_key", "groq_api_key", mode="before")
    @classmethod
    def _strip_key_quotes(cls, v: str) -> str:
        """Strip surrounding quotes that editors sometimes leave in .env values.

        e.g. OPENAI_API_KEY="" → "" which becomes an empty string that then
        produces an illegal ``Authorization: Bearer `` header.
        """
        if isinstance(v, str):
            return v.strip('"').strip("'").strip()
        return v

    class Config:
        env_file = ".env"
        case_sensitive = False


settings = Settings()