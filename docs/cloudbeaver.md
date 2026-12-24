# CloudBeaver

Abra http://127.0.0.1:8978 e crie o administrador local no primeiro acesso.
O volume cloudbeaver_workspace guarda a configuração. Em Nova conexão,
escolha Trino, host `trino`, porta `8080`, usuário `morfeu`, senha em branco,
catálogo `iceberg` e schema `morfeu`. O host é o nome do serviço na rede
Compose. O primeiro uso pode exigir o download do driver JDBC.
Após o primeiro checkpoint, execute
`SELECT count(*) FROM iceberg.morfeu.topologia_rede`.
