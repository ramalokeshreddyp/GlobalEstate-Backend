from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    region: str = "us"
    database_url: str
    kafka_broker: str = "kafka:29092"
    kafka_topic: str = "property-updates"
    
    class Config:
        env_file = ".env"


settings = Settings()
