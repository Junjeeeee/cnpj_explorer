
grupo 1: todos os nós contidos em: empresa -> socio -> empresa -> socio 

para cada empresa, adicionar estabelecimento e telefone/email/cep


calcular essas features:

quantidade de empresas no grupo

quantidade de pessoas no grupo

faixa de idade mediana das pessoas no grupo

quantidade de falencias no grupo

quantidade de falencias no grupo nos ultimos 6 meses

quantidade de MEI no grupo

quantidade de SIMPLES no grupo

quantidade de empresas nem MEI nem SIMPLES no grupo

porte mediano das empresas do grupo

Capital social somado do grupo

capital social medio do grupo

capital social mediano do grupo

quantidade de empresas com situação cadastral diferente de normal e falência

quantidade de menores de idade

grau médio dos telefones

grau médio dos ceps

grau médio dos emails


grupo 2:

subgrupo do primeiro, considerar somente empresa -> socios

(estabelecimento e email, cep e telefone tbm)


quantidade de sócios pf

quantidade de sócios pj

faixa de idade mediana dos sócios

quantidade de menores de idade

faixa de idade do sócio administrador

grau de telefone cadastrado

grau de cep cadastrado

grau de email cadastrado


grupo 3:

grupo 1 + o caminho

empresa -> estabelecimento -> telefone/cep/email -> estabelecimento -> empresa -> socio


Mesmas features do grupo 1

Obs: não expandir caso email/telefone tenham grau maior que 20
