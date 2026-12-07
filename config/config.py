from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """
    Class with settings configuration

    Reads settings from env file
    """
    db_url:str="jdbc:postgresql://localhost:5433/pagila"
    db_user:str="postgres"
    db_password:str="123456"
    db_driver:str = "org.postgresql.Driver"

    model_config = SettingsConfigDict(
        env_file = Path(__file__).parent / ".env",
        env_file_encoding = "utf-8",
        extra = "ignore"
    )