.RECIPEPREFIX := >
.PHONY: up down ps logs psql reset

up:
> docker compose up -d --wait

down:
> docker compose down

ps:
> docker compose ps

logs:
> docker compose logs -f postgres

psql:
> docker compose exec postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'

reset:
> docker compose down -v
