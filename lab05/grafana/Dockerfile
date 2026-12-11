# Источник данных и дашборд кладутся в образ, а не монтируются: в пайплайне
# docker-in-docker демон не видит файлов задания. После правки
# dashboards/lab05.json образ пересобирает make dashboard.
FROM grafana/grafana:13.2.3
COPY provisioning /etc/grafana/provisioning
COPY dashboards /var/lib/grafana/dashboards
