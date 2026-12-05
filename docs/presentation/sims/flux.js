/*
  Simulation « flux » (diapositive 6) : le parcours d'une vraie mesure, avec HDFS pour socle.
  Comme src/energy_streaming/pipeline.py : trois requêtes Structured Streaming chaînées par HDFS.
  audit (Kafka → HDFS livraisons, tout, même invalide) · acceptation (livraisons → contrôle, doublons
  → HDFS mesures acceptées) · fenêtres (mesures acceptées → fenêtres de 5 min → Cassandra, RF 2).
  Chaque requête a son point de reprise dans HDFS ; le batch de référence relit HDFS et compare.

  0 au repos · 1 la ligne 17:24 · 2 identifiant · 3 Kafka · 4 audit · 5 acceptation · 6 fenêtres
  7 batch : identiques · 8 régime continu (seule étape avec une boucle d'ambiance).

  Chaque étape est une liste d'actions datées (ms). Afficher l'étape k = appliquer instantanément les
  actions des étapes 1..k ; avancer d'une étape = jouer ses actions dans le temps. Une seule source de vérité,
  donc go(k) est idempotent, en avant, en arrière ou en saut.

  Données réelles : IDS = event_id des lignes 1 à 600 du fichier (4 premiers et 4 derniers caractères du
  SHA-256 de « empreinte:house01:ligne », comme src/energy_streaming/source.py) ; KW = Global_active_power
  des mêmes lignes, en watts. La ligne 1 est le 16/12/2006 17:24, 4,216 kW ; les minutes sont contiguës.
  La clé house01 tombe dans P0 (murmur2, 3 partitions) : avec un seul compteur, P1 et P2 restent vides.
*/
(() => {
  'use strict';
  const IDS = 'a1f03f698db67fcca76fb8851e973037ef60ce011a797d088cf1318173576b35896b85d18822159efa5f89de2f0088cc41e658cffc630e499de7dbfffa6cfa772164f588ce485c25428a5aec1b84aac08c9f39b74614005860a71686978f407eb825003516a8536836a2a45f16e9211678f353874a233cf55f4d32700c100af919218e9be6bfeab8a646214bb25b32edb2a18a9824d3b4a8dbacf6108f1640b7cf7778c34528284b3da71bd06a12e9ad3a9786a6bd0e4f1495e9ff4d41ff87374e951ba397d76a3a51231bb4fd35dac3144f61b27a4a6bfb47fe12cafef6739ca77b0ca173592e6bdbe68604e5e39c35b4197c58fcca5a93cbf2289e985a32eeb52816758923654b98b18acb2f1f7b4ef0638633163b3b3ae55ff5b62b7d9bdf19f0e0459118b46aa9f46d78203be26f2ab1497c3dbbef1af66c1369916a0d5818e56e3665a1567e3e93b8f117c0fa377de437849e706f26d837ac6731b469881791e47e04b54e590894198ee2ea10de9a54d37ed3cd8bba5d112278e2a6658c16acaebc1d6da7e331b73b611a68b911760e02c4c1de4cac63d075a8195abe9d5b1235261de3958425d6dbb55c5a91c91014a98ee0e33e1dfbf1c979834e8a5ffb2b4fd945ff1b61f5b23cd8914d95c551f6967a67d6d241bc72b4a8b04f0545d4dac7c9d0d0dcbfe3e1844242c9d1829d0be1102034aeb5519f2b7aeb4ca9dd3527db7f30f5b813a12ed4e3df00e518f86a4a6ee181d83d1b674e73c56bf75a1955889133d5c60571bbe7b996ff72cacea675d53ca69eaea2782ed3f33c125f088a37ca4bb87a70b78d76a035c855a8afbb12dcae3d097727c77958104f59bb48e677d8279b2f7180ff1a038bf10810d7e83fc284852cff5f89a94f2bd5a78e432c0653e87ff6d5822bc70dc631d19d2aa33e0f84c0a9de472920c040d6c255013f3bdc2f46f407e6de218a1bbba4d2f10df7c5d3eafd88aa31c01942f991a150ca65dab1e17b7419396c1ceb68814b564fd013a871a3c703373b092c1ad869fefe21c08504405d0b75ad5103ea1d4b958f6c6f1ac203a6876d1be05bffcaf7e71148d567cd3dfb5d25d6f8048bd10b27eb9d11a8a6350ff3355b0a1b31d62bd2b6ef7f6eb0b4bea451b411b9f379ec5c0e5d9225943e458a73bb5fcad6b571dcbe28191a09ce707b0842459d123e6b75e62c748a762f9702d931a7c47b19f689348ad893f41e748019c7cfdb30abe6a6a4378562c644689f2d9990b1b55c95666f57ae6b2042986f64824736fe7c7f452f9d9c20fac0f9dc158f38b682314ed9891c8465d0498de4c5b4f1443cd4ef333cef83ad628ceaa923fd43603d2fc1d545dca26c1d4c14077c5f2d33245332cd30b4523982578d68762a0e11d5b8d84d0394f27f6f3de3a15897c1f056488fbe74f15263df6b3c586d7c15c7eed74a89f413c341d3cad537d287b1c7ef4816d760de5ca9c9faeeffdd2e0ecb879d0baad7ddaa5d1df491b5b295a231979553efd477ac343b0b7e26f0b5f8b99f2a42491a8f54815017a0b65da7a4723b4cc9888458154972d0ee1ac508857af3b3c5a59f6ec6b8686dda3b94775d5a7f1997e9194563ace4df3327ef092fbf73eac599bda3d4253ee618d746e38adbacb96f26559a5670c4fe0e015b6345708d87c3e8be6395958d0ddc099a3bfc8abf6bec7c030fb66845bffa4dd3dd4fc07d5b9c38497d7655c253c956cedb62c49bb842d866917b6666135b0b7d178ecb79216f3494de05138ec54f96cbdee29fbbfd9a9defb74e65784ab3e6ba93ae79cb29bdb06082c53eaaddf2b5d6486701567d6bb2479ada7215389c67b3ca9753c366aa48be74b765b3a35c5d7fcb6a5a8c40565398a3aec6ee834afdee15cfe47e49392cd7995947d7e9a7930f4d503fd63f8e5b0e0c62bf387ae3d8b8955274f2bf8f6707d283c4c32243e2b1094eea612f95ff9060470a504e547c2ea9aec35ac9cc0f0e8d96761738cc92de849f385736fb8e1c62137011333e42aaef7264e51c1bea915560d30f8a64ee0e697de76a1976707a3a16924e61ee4509f8f39776f18c5c73f3f626d685b5abde650970f6187699610f17a4a4f25ccabc665f51b28bd22f539e20361ee05d073410228614793c3a388353d1b632edd2a756430193ef15b3db18415f5bc3014bb20d08586891c7a0b744f2545fefe56abbcb8a3307a1e7c55a2cab0387541e3fb5f5f383bb73607e6802b8c26eb8bce89ffe08818a27dc2eeb28ac7ffc9795fff2bd31715604dbf6b8a20b0cfc76e9a2599e798c009b362cfe5441d79415fbfa105534a037105c5f152e82906fe1f4b48b0b6962a57644b2c082cdef33cc041eca804044da1b11dbc08b0c1433a53dac814d80a54c4ff175759bc5cf7558ece970cb22309f0910f4196c921aa3fd390843f62cd082a93c14663b154ef33976d8d08690212418b0ac3ffc3d60990eb63935910a4d0cc7f7f5855c9ba0e4c3b6c990f7459debadf47daf429d5f94fc2999dd5b702b42d5b1dd4c2105336895ee1358d0c190343350e31897d024c9afeb26e61c0dd70e331970af3fd91605975cf60229b749d72dd75c38c32017ea06fe9a2802059fbc30e7d0ef375bb45bbddb0453bd6711b711ed3eece6d5ccc60137fdc77dc2c3d4917155d8a375b757b2bfe2087f9adee0b07bfe8905783cdbeb65ecbcd9b3224aef4814d4a2f971200cf9a4712873837219de98aff36ec46b5b82337decde7dd9f65ebb88919289801b2da76e77b9c7c8b7203e8ff541770741e941de01904551aa033f1af24427e7bae7e2c4033c658b8c9cbc81d85722bd8d0f79ad7d99d00ca64c7b64b6109b09b737bde5a5c039d812b3419b1115d71c23884556240c44773767c80b6a0f0cbf7847abef48628ac5c67ba0a5fe1311b6b6e263181ff96e3d8f8815e0d90cf95e6df8faef8de4c145055268a8136d5305eb08b481dbb3e1c4ba9e9764c305a442d130e4fd7b4e3d94b1b3e21ddd9fb2b722a675d2011a796384e343428c344d86afb2e6f92bb4019a6801b8f4a7df9c2c1c82abf60f909607e78a728ec4926ec336343afd2665815b182986286563905155f29b464795cf2df886fac35e71c2454e93b9001ab639f1959bb1c4fd52a965da7682065e16a0275a64f2615123f81e46b7898b06748fdeed33714388c8fae727c51101ecbe71b71f1bedd1cd3731eee588085a229bd160e5480de137f4121e77081157f3a11eb842ee002467732d428177f2b8f242f9e8b093a98d91977fd054929a0b396d60b3f4165c28345cb5983403704a21a12a87141e44f2df2cf27f22629648978c9706c33cf0b715066b64b7f4c94201fdbd0774d988462ade6a503b0b80b09fe4b1d16d89';
  const KW = '421653605374538836663520370237003668366244485412522452684054338432703430326637285894770670265174447432483236322832583178272037584342451240582472279026242772374049286052675264746308446433963090373023082388459845244202447228522928294029342926345248704868486631762920293029122608271435386072453644082912232622642270225821882978420042044218278625402496233623222448429842304230392442184224407036123458343433663404338236163476339434003414343234183392339433943406342034183422333233163334326234763620361036463614340833883372337033423284327633823418339634063406339233783368335033523364338034043378338833763254321432023202321232063214320632223216321631943278328232923316337034203410340034003388337033323310331233143302330233003290328632303218325832643260326232643238322832223226320631883196320432323254337633723366338634963426344034403454345034803474345618322044335432823308331433061692334233543334333027402188333033403306304417663376341434263420187634423414341225422820341033922878184834943420322619483392336833781872321233463308330223602652339233983424186032503502348434781696349434823480347423082926347234803454346417863182337833723362311216143358338833922810218033703326277823580960160623502428207807802426241224281530138824242428238803762202243023461916038423342320230623060436158423282326233418460284234223922414241407541420246824742488181006742444241024122206037021042404241823421262085223402336233423301038038623502346234618341222234223341666119823502398244404062434250225181516149825082504249208142304253023780384237023582352041626542540252612063844412234581988059612902730273427642586104415203038297428462848285824720658083826082598256025262472165804220790243623962338230402760712233223442354233223680612028619522376237424061004038814582480245424682028038209022466245624502448093002861376245624562444212203560952242624202412100804302676376645825282236232504618524248603738342652545246521638582822384046364634465231301756347845003552394024402080365244324460218623583954374639443680167032144500380026642528266842564126321605742344380446223218077405721952260826002568133403621238244824261794028806082426244224280674030620902508222803080290244225142506038805382496247024480820030824502432244419700256050823702352214002120992236223841928021806562398241216720226163223522328073202062332239024760604038017742520254222280590135427342734200204720876232423422326030202082022235623462240022404242344230823381480';
  const NB = ' ', NN = ' ';             // espace insécable ; espace fine insécable
  const CAP = [
    `Une architecture répartie, HDFS au centre, chaque donnée en deux copies.`,
    `Une vraie mesure du fichier UCI${NB}: le 16/12/2006 à 17:24, le logement consomme 4,216${NN}kW.`,
    `Le producteur lui donne un identifiant stable, tiré de son numéro de ligne, et la publie dans Kafka.`,
    `Kafka la range dans la partition de son compteur, P0, en deux copies.`,
    `L’audit l’écrit dans HDFS, au journal des livraisons, avec son motif de rejet${NB}: rien n’est jeté.`,
    `L’acceptation garde les mesures valides et sans doublon, et les écrit dans HDFS et Cassandra.`,
    `L’étape fenêtres relit HDFS, met à jour les cinq fenêtres qui contiennent 17:24 et les écrit dans Cassandra.`,
    `Le batch relit les mesures acceptées dans HDFS, recalcule les fenêtres et les compare à Cassandra.`,
    `HDFS est le socle${NB}: il relie les trois étapes et garde leurs points de reprise.`
  ];
  // Composants mis en avant à chaque étape (les autres s'estompent légèrement) ; HDFS reste net de 4 à 7
  const FOCUS = [null, ['file'], ['file', 'c_fp', 'prod', 'key', 'c_pk'], ['key', 'c_pk', 'kafka'],
    ['kafka', 'c_ka', 'spark', 'audit', 'c_al', 'hdfs'], ['spark', 'c_la', 'accept', 'c_aa', 'hdfs'],
    ['spark', 'c_aw', 'windows', 'c_wc', 'cass', 'hdfs'], ['hdfs', 'c_hb', 'cass', 'c_cb', 'batch'], null];

  // ---- Géométrie (px CSS dans la boîte 1120 × 500) ----
  const Y = 210;                                   // axe de la mesure : producteur, broker 1, audit
  const KX = 176, KC = [286, 323, 360], KR = [210, 248, 286];
  const SC = [486, 630, 774];                      // colonnes : étapes Spark au-dessus, zones HDFS en dessous
  const ZC = SC.map(x => x + 68), HY = [320, 350, 380], CY = [108, 146];
  const X0 = 786, MIN = 112 / 9;                   // échelle des fenêtres (17:20 → 17:29)
  const kwTxt = `4,216${NN}kW`;

  // Un bloc arrive sur un nœud, puis sa copie descend vers un autre nœud
  const copy = (t, a, b, x, y1, y2) => [{ t, on: a }, { t, pulse: a, s: 1.25 },
    { t: t + 120, d: 300, move: [x, y1, x, y2] }, { t: t + 420, on: b }, { t: t + 420, pulse: b, s: 1.25 }];
  const STEPS = [[],
    [{ t: 80, on: 'hl' }, { t: 80, on: 'row1' }],
    [{ d: 380, ink: 'c_fp' }, { t: 400, on: 'idon' }, { t: 400, d: 520, scramble: 1 },
      { t: 760, on: 'key' }, { t: 1000, d: 520, ink: 'c_pk' }],
    [{ on: 'keyon' }, { t: 160, on: 'p0' }, { t: 420, on: 'kt1 kc1' }, { t: 420, pulse: 'kc1' },
      { t: 680, d: 400, move: [KC[0], KR[0], KC[0], KR[1]] }, { t: 1080, on: 'kt2 kc2' }, { t: 1080, pulse: 'kc2' }],
    [{ pulse: 'kc1' }, { t: 100, d: 480, ink: 'c_ka' }, { t: 580, on: 'sa ca' }, { t: 580, pulse: 'ca', s: 1.08 },
      { t: 760, d: 340, ink: 'c_al' }, ...copy(1100, 'dl1', 'dl2', ZC[0], HY[0], HY[1]),
      { t: 1640, on: 'k0' }, { t: 1640, pulse: 'k0' }],
    [{ d: 440, ink: 'c_la' }, { t: 440, on: 'sc' }, { t: 480, d: 260, draw: 'ckv' }, { t: 640, d: 260, draw: 'ckd' },
      { t: 900, on: 'cc' }, { t: 900, pulse: 'cc', s: 1.08 }, { t: 960, d: 360, ink: 'c_aa' },
      ...copy(1320, 'da2', 'da3', ZC[2], HY[1], HY[2]),
      { t: 1820, on: 'k1' }, ...[0, 1, 2].map(i => ({ t: 1820 + i * 90, pulse: 'k' + i }))],
    [{ d: 340, ink: 'c_aw' }, { t: 340, on: 'sw' }, { t: 400, on: 'band' },
      ...[0, 1, 2, 3, 4].map(k => ({ t: 460 + k * 110, on: 'bar' + k })),
      { t: 1000, on: 'k2' }, { t: 1000, pulse: 'k2' }, { t: 1000, d: 300, ink: 'c_wc' },
      ...[0, 1, 2, 3, 4].flatMap(i => [{ t: 1300 + i * 90, on: 'cs' + i }, { t: 1300 + i * 90, pulse: 'cs' + i }])],
    [{ d: 300, ink: 'c_hb' }, { t: 300, on: 'batch' }, { t: 420, d: 440, ink: 'c_cb' },
      { t: 920, d: 360, draw: 'ckb' }, { t: 960, on: 'ident' }],
    []
  ];

  const ease = p => (p < .5 ? 4 * p * p * p : 1 - Math.pow(-2 * p + 2, 3) / 2);
  const easeOut = p => 1 - Math.pow(1 - p, 3);

  let root, capT, capN, dot, dot2, pool, ctx = {}, cur = 0, anim = 0, flow = null, active = false;
  const inks = {}, texts = [];
  const q = k => root.querySelectorAll(`[data-k~="${k}"]`);
  const T = k => root.querySelector(`[data-t="${k}"]`);
  const setOn = ks => ks.split(' ').forEach(k => q(k).forEach(e => e.classList.add('on')));

  // ---- Dessin ----
  function markup() {
    const tx = (x, y, s, c, a = '') => `<text x="${x}" y="${y}" class="${c}"${a}>${s}</text>`;
    const mid = ' text-anchor="middle"', end = ' text-anchor="end"';
    const row = (x, y, w, h = 32) => `<rect class="fx-row" x="${x}" y="${y - h / 2}" width="${w}" height="${h}" rx="5"/>`;
    const conn = (id, d, cls = '') =>
      `<g data-u="${id}"><path class="fx-base${cls}" d="${d}" marker-end="url(#fx-ah)"/><path class="fx-ink" data-ink="${id}" d="${d}"/></g>`;
    const check = (k, x, y, ghost) => (ghost ? `<path class="fx-ckg" d="M${x} ${y}l4.5 4.5 8.5-9"/>` : '')
      + `<path data-k="${k}" class="fx-ck" pathLength="1" d="M${x} ${y}l4.5 4.5 8.5-9"/>`;
    const ah = (id, c) => `<marker id="${id}" viewBox="0 0 10 10" refX="8.6" refY="5" markerWidth="10" markerHeight="10"
      markerUnits="userSpaceOnUse" orient="auto"><path d="M1.6 1.4 8.6 5 1.6 8.6" fill="none" stroke="${c}"
      stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/></marker>`;
    let s = `<defs>${ah('fx-ah', '#a7b4c5')}${ah('fx-ah-on', '#1f6fd1')}</defs>`;

    // Fichier UCI (local, lu par le producteur) : extrait réel, une ligne par minute
    s += `<g data-u="file">${tx(0, 22, 'Fichier UCI', 'fx-name')}${tx(0, 43, '1 mesure par minute', 'fx-role')}
      <path class="fx-sheet" d="M0 54H130L140 64V160H0Z"/><path class="fx-fold" d="M130 54V64H140"/>
      ${tx(10, 77, '16/12/2006', 'fx-lab fx-ter')}${tx(130, 77, 'kW', 'fx-lab fx-ter', end)}
      <rect data-k="hl" class="fx-hl" x="4" y="85" width="132" height="22" rx="3"/>
      <g data-k="row1" class="fx-r1">${tx(10, 101, '17:24', 'fx-mono', ' data-t="r0t"')}${tx(130, 101, '4,216', 'fx-mono', end + ' data-t="r0v"')}</g>
      <g class="fx-rest">${tx(10, 125, '17:25', 'fx-mono', ' data-t="r1t"')}${tx(130, 125, '5,360', 'fx-mono', end + ' data-t="r1v"')}
      ${tx(10, 149, '17:26', 'fx-mono', ' data-t="r2t"')}${tx(130, 149, '5,374', 'fx-mono', end + ' data-t="r2v"')}</g></g>`;

    // Producteur
    s += `<g data-u="prod"><rect class="fx-box" x="0" y="180" width="140" height="60" rx="6"/>
      ${tx(12, 204, 'Producteur', 'fx-name')}${tx(12, 229, 'rejoue le fichier', 'fx-role fx-rolep', ' data-k="idon"')}
      <text data-k="idon" class="fx-id" x="12" y="229"><tspan class="fx-idl">id </tspan><tspan data-t="id">a1f0…3f69</tspan></text></g>
      <g data-u="key"><text data-k="key" class="fx-key" x="0" y="266"><tspan class="fx-lab">clé </tspan><tspan data-k="keyon" class="fx-keyv">house01</tspan></text></g>`;

    // Kafka : lignes = brokers, colonnes = partitions ; plein = leader, pointillé = copie
    s += `<g data-u="kafka">${tx(KX, 124, 'Kafka', 'fx-name')}${tx(KX, 145, '3 brokers, 2 copies', 'fx-role')}
      <rect class="fx-frame" x="${KX}" y="156" width="214" height="154" rx="10"/>
      ${KC.map((x, p) => tx(x, 180, 'P' + p, 'fx-mono fx-plab', mid + (p ? '' : ' data-k="p0"'))).join('')}`;
    KR.forEach((y, b) => {
      s += row(KX + 8, y, 198) + tx(KX + 18, y + 5.5, 'broker ' + (b + 1), 'fx-lab');
      [[b, 0], [(b + 2) % 3, 1]].forEach(([p, isCopy]) => {
        const x = KC[p], n = p ? 0 : b + 1;          // n : 1 = leader de P0 (broker 1), 2 = sa copie (broker 2)
        s += `<g class="fx-pz"${n ? ` data-k="kc${n}"` : ''}><rect class="${isCopy ? 'fx-copy' : 'fx-lead'}" x="${x - 16}" y="${y - 10}" width="32" height="20" rx="3"/>`;
        for (let i = 0; i < 3; i++) s += `<rect class="fx-tick" x="${x - 11 + i * 6}" y="${y - 6}" width="3" height="12" rx="1"/>`;
        if (n) s += `<rect class="fx-new" data-k="kt${n}" x="${x + 7}" y="${y - 6}" width="3" height="12" rx="1"/>`;
        s += '</g>';
      });
    });
    s += `<rect class="fx-lead" x="${KX}" y="322" width="22" height="14" rx="2"/>${tx(KX + 30, 334, 'leader', 'fx-lab')}
      <rect class="fx-copy" x="${KX + 94}" y="322" width="22" height="14" rx="2"/>${tx(KX + 124, 334, 'copie', 'fx-lab')}</g>`;

    // Structured Streaming : trois requêtes, chacune lit et écrit dans HDFS
    s += `<g data-u="spark">${tx(478, 22, 'Structured Streaming', 'fx-name')}${tx(478, 43, '3 requêtes chaînées par HDFS', 'fx-role')}
      <rect class="fx-frame" x="478" y="56" width="440" height="186" rx="10"/></g>`;
    const stage = (k, x, title) => `<rect data-k="${k}" class="fx-stage" x="${x}" y="64" width="136" height="170" rx="6"/>${tx(x + 12, 90, title, 'fx-name')}`;
    const cell = (k, x, t) => `<g data-k="${k}" class="fx-cell fx-pz"><rect x="${x + 12}" y="${Y - 13}" width="112" height="26" rx="3"/>${tx(x + 68, Y + 5.5, kwTxt, 'fx-mono', mid + ` data-t="${t}"`)}</g>`;
    s += `<g data-u="audit">${stage('sa', SC[0], 'Audit')}${tx(SC[0] + 12, 118, 'garde tout,', 'fx-role')}
      ${tx(SC[0] + 12, 140, 'même invalide', 'fx-role')}${cell('ca', SC[0], 'va')}</g>`;
    s += `<g data-u="accept">${stage('sc', SC[1], 'Acceptation')}
      ${check('ckv', SC[1] + 11, 114.5, 1)}${tx(SC[1] + 31, 120, 'valide', 'fx-role')}
      ${check('ckd', SC[1] + 11, 140.5, 1)}${tx(SC[1] + 31, 146, 'sans doublon', 'fx-role')}${cell('cc', SC[1], 'vc')}</g>`;
    s += `<g data-u="windows">${stage('sw', SC[2], 'Fenêtres')}`;
    for (let k = 0; k < 5; k++) {
      s += `<rect data-k="bar${k}" class="fx-bar" x="${X0 + k * MIN}" y="${124 + k * 15}" width="${5 * MIN}" height="10" rx="2"/>`;
    }
    s += `<rect data-k="band" class="fx-band" x="${X0 + 4 * MIN}" y="118" width="${MIN}" height="82"/>
      ${tx(X0 + 4.5 * MIN, 112, '17:24', 'fx-mono fx-bandl', mid + ' data-k="band" data-t="bl"')}
      <path class="fx-axis" d="M${X0} 199H${X0 + 9 * MIN}"/>
      ${tx(X0, Y + 5.5, '17:20', 'fx-mono fx-ter', ' data-t="ax0"')}${tx(X0 + 9 * MIN, Y + 5.5, '17:29', 'fx-mono fx-ter', end + ' data-t="ax1"')}</g>`;

    // HDFS : le socle. Colonnes = zones (sous l'étape qui les écrit), lignes = DataNodes ; chaque bloc en 2 copies
    s += `<g data-u="hdfs"><rect class="fx-frame fx-hdfs" x="426" y="276" width="492" height="150" rx="10"/>
      ${tx(436, 298, 'HDFS', 'fx-name')}${tx(ZC[0], 298, 'livraisons', 'fx-lab', mid)}
      ${tx(ZC[1], 298, 'points de reprise', 'fx-lab', mid)}${tx(ZC[2], 298, 'mesures acceptées', 'fx-lab', mid)}
      ${HY.map((y, n) => row(434, y, 476, 24) + tx(444, y + 5.5, 'nœud ' + (n + 1), 'fx-lab')).join('')}
      <path class="fx-div" d="M626 308V392M770 308V392"/>
      ${tx(436, 416, '3 DataNodes, chaque bloc en 2 copies', 'fx-role')}
      ${[['dl1', 0, 0], ['dl2', 0, 1], ['da2', 2, 1], ['da3', 2, 2]].map(([k, z, r]) =>
        `<rect data-k="${k}" class="fx-blk fx-pz" x="${ZC[z] - 20}" y="${HY[r] - 8}" width="40" height="16" rx="3"/>`).join('')}
      ${[0, 2].map(r => [0, 1, 2].map(i =>
        `<path data-k="k${i}" class="fx-blk fx-pz" d="M${ZC[1] - 20 + i * 20} ${HY[r] - 7}l7 7-7 7-7-7z"/>`).join('')).join('')}</g>`;

    // Cassandra : 2 nœuds, RF 2 ; les 5 lignes de windows_by_day
    s += `<g data-u="cass">${tx(940, 22, 'Cassandra', 'fx-name')}${tx(940, 43, 'RF 2 · mesures et fenêtres', 'fx-role')}
      <rect class="fx-frame" x="940" y="56" width="180" height="116" rx="10"/>
      ${tx(1112, 80, 'windows_by_day', 'fx-mono fx-ter', end)}`;
    CY.forEach((y, n) => {
      s += row(948, y, 164) + tx(958, y + 5.5, 'nœud ' + (n + 1), 'fx-lab');
      for (let i = 0; i < 5; i++) s += `<rect data-k="cs${i}" class="fx-blk fx-pz" x="${1026 + i * 18}" y="${y - 7}" width="14" height="14" rx="3"/>`;
    });
    s += '</g>';

    // Batch de référence (secondaire, en pointillé) : relit HDFS, compare avec Cassandra
    s += `<g data-u="batch"><rect data-k="batch" class="fx-batch" x="940.5" y="236" width="179" height="140" rx="6"/>
      ${tx(954, 262, 'Batch de', 'fx-name fx-sec')}${tx(954, 284, 'référence', 'fx-name fx-sec')}
      ${tx(954, 308, 'relit, compare', 'fx-role')}<path class="fx-sep" d="M954 322H1106"/>
      ${check('ckb', 954, 344.5)}${tx(973, 350, 'identiques', 'fx-ident', ' data-k="ident"')}</g>`;

    // Liaisons, au-dessus des cadres ; le chemin de la mesure fait l'aller-retour Spark ↔ HDFS
    s += conn('c_fp', 'M70 160V180') + conn('c_pk', `M140 ${Y}H183`) + conn('c_ka', `M390 ${Y}H485`)
      + conn('c_al', `M${ZC[0]} 234V275`)
      + conn('c_la', 'M604 276V266Q604 258 612 258H634Q642 258 642 250V235')
      + conn('c_aa', 'M754 234V250Q754 258 762 258H784Q792 258 792 266V275')
      + conn('c_aw', 'M890 276V235') + conn('c_wc', 'M910 114H939')
      + conn('c_hb', 'M918 350H939', ' fx-dash') + conn('c_cb', 'M1030 172V235', ' fx-dash');

    // Particules : la mesure suivie, sa copie, et le flux continu de l'étape 8
    const d = (r, k) => `<g class="fx-dot" data-${k}><circle r="${r * 2}" class="fx-halo"/><circle r="${r}" class="fx-core"/></g>`;
    s += `<g class="fx-flow">${'<circle r="4.5" class="fx-fd"/>'.repeat(16)}</g>${d(5.5, 'dot')}${d(4.5, 'dot2')}`;
    return s;
  }

  // ---- États élémentaires ----
  function setInk(id, p) {
    const o = inks[id];
    o.el.style.strokeDashoffset = o.L * (1 - p);
    if (p >= 1) o.el.setAttribute('marker-end', 'url(#fx-ah-on)'); else o.el.removeAttribute('marker-end');
  }
  const setDraw = (k, p) => q(k).forEach(e => { e.style.strokeDashoffset = 1 - p; });
  function place(g, x, y, show) { g.setAttribute('transform', `translate(${x} ${y})`); g.style.opacity = show ? 1 : 0; }
  function pulse(k, s = 1.3, delay = 0) {
    if (ctx.reduced) return;
    q(k).forEach(e => e.animate([{ transform: 'scale(1)' }, { transform: `scale(${s})` }, { transform: 'scale(1)' }],
      { duration: 420, delay, easing: 'cubic-bezier(.2,.8,.2,1)' }));
  }
  const hex = n => Array.from({ length: n }, () => '0123456789abcdef'[Math.random() * 16 | 0]).join('');
  function setFocus(list) {
    root.classList.toggle('focus', !!list);
    root.querySelectorAll('[data-u]').forEach(u => u.classList.toggle('in', !!list && list.includes(u.dataset.u)));
  }

  function exec(a, p) {
    if (a.fn) a.fn(p);
    else if (a.on) setOn(a.on);
    else if (a.ink) {
      const e = ease(p), o = inks[a.ink], pt = o.el.getPointAtLength(e * o.L);
      setInk(a.ink, e); place(dot, pt.x, pt.y, p < 1);
    } else if (a.draw) setDraw(a.draw, easeOut(p));
    else if (a.move) {
      const [x1, y1, x2, y2] = a.move, e = ease(p);
      place(dot2, x1 + (x2 - x1) * e, y1 + (y2 - y1) * e, p < 1);
    } else if (a.pulse) pulse(a.pulse, a.s);
    else if (a.scramble) T('id').textContent = p < 1 ? hex(4) + '…' + hex(4) : 'a1f0…3f69';
  }

  function run(items, done) {
    const t0 = performance.now();
    const tick = now => {
      const e = now - t0;
      let left = false;
      for (const it of items) {
        if (it.fin) continue;
        if (e < (it.t || 0)) { left = true; continue; }
        const p = it.d ? Math.min(1, (e - (it.t || 0)) / it.d) : 1;
        exec(it, p);
        if (p >= 1) it.fin = true; else left = true;
      }
      if (left) anim = requestAnimationFrame(tick); else { anim = 0; done(); }
    };
    anim = requestAnimationFrame(tick);
  }

  function stop() {
    if (anim) cancelAnimationFrame(anim);
    anim = 0;
    stopFlow();
  }

  // État complet de l'étape k, sans animation
  function render(k, focus = FOCUS[k]) {
    stop();
    root.classList.add('instant');
    root.querySelectorAll('.on').forEach(e => e.classList.remove('on'));
    Object.keys(inks).forEach(id => setInk(id, 0));
    root.querySelectorAll('.fx-ck').forEach(e => { e.style.strokeDashoffset = 1; });
    place(dot, 0, 0, false); place(dot2, 0, 0, false);
    texts.forEach(([e, v]) => { e.textContent = v; });
    for (let i = 1; i <= Math.min(k, 7); i++) {
      STEPS[i].forEach(a => {
        if (a.on) setOn(a.on); else if (a.ink) setInk(a.ink, 1); else if (a.draw) setDraw(a.draw, 1);
      });
    }
    setFocus(focus);
    capT.textContent = CAP[k];
    capT.style.opacity = capT.style.transform = '';
    capN.textContent = k === 8 ? counter(0) : '';
    root.classList.toggle('calm', k === 8);
    root.getBoundingClientRect();                  // applique l'état avant de rétablir les transitions
    root.classList.remove('instant');
    if (k === 8) startFlow();
  }

  function go(k, o = {}) {
    const from = cur;
    cur = k;
    if (o.instant || ctx.reduced || ctx.pdf || k !== from + 1) return render(k);
    render(from);
    setFocus(FOCUS[k]);
    const cap = [
      { d: 160, fn: p => { capT.style.opacity = 1 - p; capT.style.transform = `translateY(${-6 * p}px)`; } },
      { t: 160, fn: () => { capT.textContent = CAP[k]; } },
      { t: 160, d: 320, fn: p => { const e = easeOut(p); capT.style.opacity = e; capT.style.transform = `translateY(${8 * (1 - e)}px)`; } }
    ];
    run([...cap, ...STEPS[k].map(a => ({ ...a }))], () => render(k));
  }

  // ---- Étape 8 : flux continu (une mesure réelle par minute de données, toutes les 380 ms) ----
  const at = j => j % 600;      // ponytail: 600 lignes embarquées (10 h de données), puis on reboucle
  const hhmm = j => new Date(Date.UTC(2006, 11, 16, 17, 24 + at(j))).toISOString().slice(11, 16);
  const counter = j => { const n = at(j) + 1; return `${hhmm(j)} · ${n.toLocaleString('fr-FR')} mesure${n > 1 ? 's traitées' : ' traitée'}`; };
  const kw = j => { const v = KW.substr(at(j) * 4, 4); return v[0] + ',' + v.slice(1); };
  const eid = j => { const v = IDS.substr(at(j) * 8, 8); return v.slice(0, 4) + '…' + v.slice(4); };

  // Le trajet d'une mesure : chaque liaison, puis l'événement déclenché à l'arrivée
  const ROUTE = [['c_fp', 'prod'], ['c_pk', 'kafka'], ['c_ka', 'audit'], ['c_al', 'deliv'], ['c_la', 'accept'],
    ['c_aa', 'acc'], ['c_aw', 'win'], ['c_wc', 'cass']];
  function plan() {
    const segs = [], evs = [[0, 'file']];
    let t = 0;
    ROUTE.forEach(([id, ev], i) => {
      const d = Math.max(170, inks[id].L / .3);
      segs.push({ id, t, d }); t += d; evs.push([t, ev]); t += i === 1 ? 160 : 80;
    });
    return { segs, evs, total: t };
  }

  function fire(ev, j) {
    if (ev === 'file') {
      [0, 1, 2].forEach(r => { T('r' + r + 't').textContent = hhmm(j + r); T('r' + r + 'v').textContent = kw(j + r); });
    } else if (ev === 'prod') T('id').textContent = eid(j);
    else if (ev === 'kafka') { pulse('kc1'); pulse('kc2', 1.3, 160); }
    else if (ev === 'audit') { T('va').textContent = kw(j) + NN + 'kW'; pulse('ca', 1.08); }
    else if (ev === 'deliv') { pulse('dl1', 1.25); pulse('dl2', 1.25, 140); if (j % 4 === 0) pulse('k0'); }
    else if (ev === 'accept') { T('vc').textContent = kw(j) + NN + 'kW'; pulse('cc', 1.08); }
    else if (ev === 'acc') { pulse('da2', 1.25); pulse('da3', 1.25, 140); if (j % 4 === 1) pulse('k1'); }
    else if (ev === 'win') {
      T('bl').textContent = hhmm(j);
      T('ax0').textContent = hhmm(j - 4); T('ax1').textContent = hhmm(j + 5);
      if (j % 4 === 2) pulse('k2');
    } else if (ev === 'cass') {
      for (let i = 0; i < 5; i++) pulse('cs' + i, 1.3, i * 40);
      capN.textContent = counter(j);
    }
  }

  function startFlow() {
    if (!active || ctx.reduced || ctx.pdf || flow) return;
    const P = plan(), PERIOD = 380, t0 = performance.now() + 250, live = [];
    let next = 1;
    flow = { raf: 0 };
    const tick = now => {
      while (t0 + (next - 1) * PERIOD <= now) { live.push({ j: next, s: t0 + (next - 1) * PERIOD, last: -1 }); next++; }
      let di = 0;
      for (let i = live.length - 1; i >= 0; i--) {
        const r = live[i], e = now - r.s;
        P.evs.forEach(([t, ev]) => { if (r.last < t && t <= e) fire(ev, r.j); });
        r.last = e;
        P.segs.forEach(sg => {
          if (e < sg.t || e >= sg.t + sg.d || di >= pool.length) return;
          const o = inks[sg.id], pt = o.el.getPointAtLength((e - sg.t) / sg.d * o.L);
          pool[di].setAttribute('cx', pt.x); pool[di].setAttribute('cy', pt.y); pool[di].style.opacity = 1; di++;
        });
        if (e > P.total) live.splice(i, 1);
      }
      for (; di < pool.length; di++) pool[di].style.opacity = 0;
      flow.raf = requestAnimationFrame(tick);
    };
    flow.raf = requestAnimationFrame(tick);
  }

  function stopFlow() {
    if (!flow) return;
    cancelAnimationFrame(flow.raf);
    flow = null;
    pool.forEach(c => { c.style.opacity = 0; });
  }

  Deck.registerSim('flux', {
    steps: 8,
    mount(el, c) {
      ctx = c;
      root = document.createElement('div');
      root.className = 'sim-flux';
      root.innerHTML = `<svg viewBox="0 0 1120 500" width="1120" height="500" aria-hidden="true">${markup()}</svg>
        <p class="fx-cap"><span class="fx-capt"></span><span class="fx-count"></span></p>`;
      el.appendChild(root);
      capT = root.querySelector('.fx-capt');
      capN = root.querySelector('.fx-count');
      dot = root.querySelector('[data-dot]');
      dot2 = root.querySelector('[data-dot2]');
      pool = [...root.querySelectorAll('.fx-fd')];
      root.querySelectorAll('[data-ink]').forEach(p => {
        const L = p.getTotalLength();
        inks[p.dataset.ink] = { el: p, L };
        p.style.strokeDasharray = `${L} ${L + 2}`;
      });
      root.querySelectorAll('[data-t]').forEach(e => texts.push([e, e.textContent]));
      cur = 0;
      render(0);
    },
    go,
    final() { cur = 7; render(7, null); },
    enter() { active = true; },
    leave() { active = false; stop(); }
  });
})();
