"""
Entry point for running the pagila spark analytics pipeline
"""
from bootstrap import bootstrap

if __name__ == "__main__":
    bootstrap(name = 'pagila_analytics',shuffle_partitions=16)






















