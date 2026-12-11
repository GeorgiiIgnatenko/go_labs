# Конфигурация кладётся в образ, а не монтируется: в пайплайне docker-in-docker
# демон не видит файлов задания.
FROM prom/prometheus:v3.15.0
COPY prometheus.yml /etc/prometheus/prometheus.yml
