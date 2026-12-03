"""Демонстрационный граф: люди, организации и город.

Загружается одной транзакцией 2PC. Вершины распределены по двум узлам хэшем
идентификатора, поэтому часть связей проходит между узлами.
Сначала идут вершины, затем рёбра: порядок операций внутри узла важен.
"""

DEMO_QUERIES = [
    # люди
    'CREATE (anya:Person {name: "Аня", city: "Тула"})',
    'CREATE (boris:Person {name: "Борис", city: "Тула"})',
    'CREATE (vika:Person {name: "Вика", city: "Москва"})',
    'CREATE (gleb:Person {name: "Глеб", city: "Тула"})',
    'CREATE (dima:Person {name: "Дима", city: "Москва"})',
    'CREATE (lena:Person {name: "Лена", city: "Тула"})',
    'CREATE (oleg:Person {name: "Олег", city: "Москва"})',
    'CREATE (maria:Person {name: "Мария", city: "Тула"})',
    'CREATE (ivan:Person {name: "Иван", city: "Москва"})',
    # организации и город
    'CREATE (tulgu:Org {name: "ТулГУ"})',
    'CREATE (lab:Org {name: "Graph Lab"})',
    'CREATE (tula:City {name: "Тула"})',
    # дружба
    'CREATE (anya)-[:FRIEND]->(boris)',
    'CREATE (anya)-[:FRIEND]->(gleb)',
    'CREATE (boris)-[:FRIEND]->(vika)',
    'CREATE (gleb)-[:FRIEND]->(lena)',
    'CREATE (lena)-[:FRIEND]->(anya)',
    'CREATE (maria)-[:FRIEND]->(ivan)',
    'CREATE (ivan)-[:FRIEND]->(dima)',
    # учёба, работа, проживание
    'CREATE (anya)-[:STUDIES_AT]->(tulgu)',
    'CREATE (gleb)-[:STUDIES_AT]->(tulgu)',
    'CREATE (vika)-[:STUDIES_AT]->(tulgu)',
    'CREATE (oleg)-[:WORKS_AT]->(lab)',
    'CREATE (maria)-[:WORKS_AT]->(lab)',
    'CREATE (anya)-[:LIVES_IN]->(tula)',
    'CREATE (gleb)-[:LIVES_IN]->(tula)',
]