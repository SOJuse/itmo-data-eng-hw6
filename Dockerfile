FROM python:3.11-slim-bookworm

# Java берём готовой из образа Temurin, а не через apt: на этой машине часы отстают,
# и apt-get update отказывается от Release-файлов «из будущего»
COPY --from=eclipse-temurin:17.0.17_10-jre /opt/java/openjdk /opt/java/openjdk
COPY --from=ghcr.io/astral-sh/uv:0.11.28 /uv /usr/local/bin/uv
ENV JAVA_HOME=/opt/java/openjdk \
    UV_PROJECT_ENVIRONMENT=/opt/venv UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never \
    PATH=/opt/venv/bin:/opt/java/openjdk/bin:$PATH PYTHONUNBUFFERED=1 PYTHONUTF8=1

# jar-ы только для усложнения: Spark SQL читает те же таблицы через JdbcCatalog поверх того же SQLite
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.2/iceberg-spark-runtime-3.5_2.12-1.10.2.jar \
    /opt/jars/iceberg-spark-runtime.jar
ADD https://repo1.maven.org/maven2/org/xerial/sqlite-jdbc/3.53.4.0/sqlite-jdbc-3.53.4.0.jar \
    /opt/jars/sqlite-jdbc.jar

WORKDIR /work
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project
