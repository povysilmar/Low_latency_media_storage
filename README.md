Úlohu jsem si vybral, protože se nejvíce blížila problémům, kterým jsme se zabývali ve škole - řešení asynchronních I/O operací, návrh API, efektivní práce s pamětí..

Samotné ukládání dat jsem pro požadavek read/write-heavy vyřešil pomocí DashMap. Ta mi i díky interní synchronizaci umožnila snadnou práci s paralelním přístupem k datům bez toho, aby se vlákna navzájem blokovala. Navíc díky jejímu shardování a efektivitě vyhledávání (O(1)) byla ideální pro scénář, kde očekáváme obrovské množství dat a časté aktualizace.
V mapě je pod klíčem (URL cestou ke streamu) uložena struktura obsahující data ve formě Vec<bytes::Bytes>, kterou jsem vybral místo např. Vec<u8> pro minimalizaci kopírování dat, což nám umožní efektivnější přístup v Get Handleru.

Největší zásek jsem ovšem měl u problému, kdy se mi zasekával stream - respektive PUT handler, který občas neukončil zápis dat a nezměnil tak status části dat na finished. Problém byl v tom, že občas nebyl přijat zero-length chunk a tak nebyl příjem dat ukončen - server zůstal viset na stream.next().await. Po dlouhém bádání jsem objevil, že problém byl, že producent dat rovnou dělal half-close spojení, což způsobovalo, že server nedostal očekávaný zero-length chunk. Řešením byla konfigurace Hyper vrstvy tak, aby správně obsloužila ukončení HTTP spojení a problém odstranila.

Řešení není zatím optimální, co se týče správy starších dat. Server aktuálně spoléhá na přijetí DELETE requestů. Pokud by ho klient neposlal, data zůstanou v paměti a mohla by následně způsobit její přetečení. Řešením by bylo přidání například nějakého asynchronního procesu, který by pravidelně kontroloval a odstraňoval starší data, která již nebudou potřebná.

Z pohledu performance je řešení poměrně efektivní, díky snaze o minimalizaci kopírování dat a použití DashMap a bytes::Bytes. Ovšem pokud bych implementoval LIST metodu ze sekce NICE-TO-HAVE, bylo by třeba zvolit jinou, nebo vytvořit další doplňkovou datovou strukturu.

API je v aktuální verzi ovšem plně otevřené. Pro produkční nasazení by bylo třeba udělat autentizaci a nějakou autorizační logiku, kde na dané cestě může provádět změny či přidávat jen majitel streamu.

Úloha byla časově náročnější, především kvůli debugování problému se zasekáváním a také práci v novém prostředí. Research mi trval okolo 4 hodin, samotná implementace pak přibližně 10 hodin a debugování a řešení zmíněného problému tak 15.