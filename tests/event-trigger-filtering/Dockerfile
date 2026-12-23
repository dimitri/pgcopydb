FROM pagila

WORKDIR /usr/src/pgcopydb
COPY ./copydb.sh copydb.sh
COPY ./source.sql source.sql
COPY ./target-existing.sql target-existing.sql
COPY ./exclude.ini exclude.ini

USER docker
WORKDIR /usr/src/pgcopydb/
CMD ["/usr/src/pgcopydb/copydb.sh"]
