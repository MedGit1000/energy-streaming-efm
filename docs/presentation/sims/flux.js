/*
  Simulation « flux » (diapositive 5) : le parcours d'une vraie mesure du fichier UCI.
  0 architecture au repos · 1 la ligne 17:24 · 2 identifiant et publication · 3 Kafka, P0, deux copies
  4 Spark : contrôle et 5 fenêtres · 5 HDFS : mesure et reprise · 6 Cassandra, RF 2
  7 batch de référence : identiques · 8 régime continu (seule étape avec une boucle d'ambiance).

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

  const CAP = [
    'Une architecture répartie, chaque donnée en deux copies, un résultat vérifiable.',
    'Une vraie mesure du fichier UCI : le 16/12/2006 à 17:24, le logement consomme 4,216 kW.',
    'Le producteur lui donne un identifiant unique, calculé à partir de sa ligne, et la publie.',
    'Kafka la range dans la partition de sa clé, P0, et la garde en deux copies.',
    'Spark la contrôle et la retient ; elle comptera dans les cinq fenêtres de 5 minutes qui contiennent 17:24.',
    'HDFS garde la mesure acceptée, d’où partent les fenêtres, et le point de reprise du traitement, en deux copies.',
    'Les cinq fenêtres mises à jour sont écrites dans Cassandra, sur les deux nœuds.',
    'Le batch relit HDFS et recalcule les fenêtres : identiques à celles de Cassandra.',
    'En régime normal : le même parcours, une mesure après l’autre, rejoué ici en accéléré.'
  ];
  // Composants mis en avant à chaque étape (les autres s'estompent légèrement)
  const FOCUS = [null, ['file'], ['file', 'c_fp', 'prod', 'key', 'c_pk'], ['key', 'c_pk', 'kafka'],
    ['kafka', 'c_ks', 'spark'], ['spark', 'c_sh', 'hdfs'], ['spark', 'c_sc', 'cass'],
    ['hdfs', 'cass', 'c_hb', 'c_cb', 'batch'], null];

  // ---- Géométrie (px CSS dans la boîte 1120 × 500) ----
  const Y = 210;                                   // axe de la mesure : producteur, P0, worker 1
  const KX = 206, KC = [287, 357, 427], KR = [210, 248, 286];
  const SX = 512, X0 = 530, MIN = 166 / 9;         // Spark ; échelle des fenêtres (17:20 → 17:29)
  const HX = 752, HC = [856, 923], HR = [104, 142, 180], CR = [316, 354];

  const STEPS = [[],
    [{ t: 80, on: 'hl' }, { t: 80, on: 'row1' }],
    [{ d: 380, ink: 'c_fp' }, { t: 400, on: 'idon' }, { t: 400, d: 520, scramble: 1 },
      { t: 760, on: 'key' }, { t: 1000, d: 560, ink: 'c_pk' }],
    [{ on: 'keyon' }, { t: 160, on: 'p0' }, { t: 420, on: 'kt1 kc1' }, { t: 420, pulse: 'kc1' },
      { t: 680, d: 420, move: [KC[0], Y, KC[1], Y] }, { t: 1100, on: 'kt2 kc2' }, { t: 1100, pulse: 'kc2' }],
    [{ pulse: 'kc1' }, { t: 120, d: 380, ink: 'c_ks' }, { t: 500, on: 'w1' }, { t: 500, pulse: 'w1', s: 1.12 },
      { t: 760, d: 320, draw: 'ck1' }, { t: 1100, on: 'band' },
      ...[0, 1, 2, 3, 4].map(k => ({ t: 1180 + k * 120, on: 'bar' + k }))],
    [{ d: 520, ink: 'c_sh' }, { t: 520, on: 'hm1' }, { t: 520, pulse: 'hm1' },
      { t: 700, d: 340, move: [HC[0], HR[0], HC[0], HR[1]] }, { t: 1040, on: 'hm2' }, { t: 1040, pulse: 'hm2' },
      { t: 1160, on: 'hr2' }, { t: 1160, pulse: 'hr2' },
      { t: 1320, d: 340, move: [HC[1], HR[1], HC[1], HR[2]] }, { t: 1660, on: 'hr3' }, { t: 1660, pulse: 'hr3' }],
    [{ d: 640, ink: 'c_sc' },
      ...[0, 1, 2, 3, 4].flatMap(i => [{ t: 640 + i * 110, on: 'cs' + i }, { t: 640 + i * 110, pulse: 'cs' + i }])],
    [{ d: 560, ink: 'c_hb' }, { t: 560, on: 'batch' }, { t: 660, d: 560, ink: 'c_cb' },
      { t: 1280, d: 360, draw: 'ck2' }, { t: 1320, on: 'ident' }],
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
    const row = (x, y, w) => `<rect class="fx-row" x="${x}" y="${y - 16}" width="${w}" height="32" rx="5"/>`;
    const conn = (id, d, u, cls = '') =>
      `<g data-u="${u}"><path class="fx-base${cls}" d="${d}" marker-end="url(#fx-ah)"/><path class="fx-ink" data-ink="${id}" d="${d}"/></g>`;
    const ah = (id, c) => `<marker id="${id}" viewBox="0 0 10 10" refX="8.6" refY="5" markerWidth="10" markerHeight="10"
      markerUnits="userSpaceOnUse" orient="auto"><path d="M1.6 1.4 8.6 5 1.6 8.6" fill="none" stroke="${c}"
      stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/></marker>`;
    let s = `<defs>${ah('fx-ah', '#a7b4c5')}${ah('fx-ah-on', '#1f6fd1')}</defs>`;

    // Fichier UCI : extrait réel, une ligne par minute
    s += `<g data-u="file">${tx(0, 22, 'Fichier UCI', 'fx-name')}${tx(0, 43, '1 mesure par minute', 'fx-role')}
      <path class="fx-sheet" d="M0 54H140L150 64V160H0Z"/><path class="fx-fold" d="M140 54V64H150"/>
      ${tx(12, 77, '16/12/2006', 'fx-lab fx-ter')}${tx(138, 77, 'kW', 'fx-lab fx-ter', end)}
      <rect data-k="hl" class="fx-hl" x="5" y="85" width="140" height="22" rx="3"/>
      <g data-k="row1" class="fx-r1">${tx(12, 101, '17:24', 'fx-mono', ' data-t="r0t"')}${tx(138, 101, '4,216', 'fx-mono', end + ' data-t="r0v"')}</g>
      <g class="fx-rest">${tx(12, 125, '17:25', 'fx-mono', ' data-t="r1t"')}${tx(138, 125, '5,360', 'fx-mono', end + ' data-t="r1v"')}
      ${tx(12, 149, '17:26', 'fx-mono', ' data-t="r2t"')}${tx(138, 149, '5,374', 'fx-mono', end + ' data-t="r2v"')}</g></g>`;
    let c = conn('c_fp', 'M75 160V180', 'c_fp');                // liaisons : dessinées au-dessus des cadres

    // Producteur
    s += `<g data-u="prod"><rect class="fx-box" x="0" y="180" width="150" height="60" rx="6"/>
      ${tx(14, 204, 'Producteur', 'fx-name')}${tx(14, 229, 'rejoue le fichier', 'fx-role fx-rolep', ' data-k="idon"')}
      <text data-k="idon" class="fx-id" x="14" y="229"><tspan class="fx-idl">id </tspan><tspan data-t="id">a1f0…3f69</tspan></text></g>
      <g data-u="key"><text data-k="key" class="fx-key" x="0" y="266"><tspan class="fx-lab">clé </tspan><tspan data-k="keyon" class="fx-keyv">house01</tspan></text></g>`;

    // Producteur → Kafka : la clé choisit la partition (fourche vers P0, P1, P2)
    c += `<g data-u="c_pk"><path class="fx-base fx-fan" d="M176 210C192 210 190 248 206 248H213" marker-end="url(#fx-ah)"/>
      <path class="fx-base fx-fan" d="M176 210C194 210 188 286 206 286H213" marker-end="url(#fx-ah)"/>
      <circle class="fx-junc" cx="176" cy="210" r="2.6"/>
      <path class="fx-base" d="M150 210H213" marker-end="url(#fx-ah)"/><path class="fx-ink" data-ink="c_pk" d="M150 210H213"/></g>`;

    // Kafka : lignes = partitions, colonnes = brokers ; plein = leader, pointillé = copie
    const lead = [0, 1, 2], copy = [1, 2, 0];
    s += `<g data-u="kafka">${tx(KX, 126, 'Kafka', 'fx-name')}${tx(KX, 147, '3 brokers, 2 copies', 'fx-role')}
      <rect class="fx-frame" x="${KX}" y="158" width="264" height="146" rx="10"/>
      ${KC.map((x, b) => tx(x, 182, 'broker ' + (b + 1), 'fx-lab', mid)).join('')}`;
    KR.forEach((y, r) => {
      s += row(KX + 8, y, 248) + tx(KX + 18, y + 5.5, 'P' + r, 'fx-mono fx-plab', r ? '' : ' data-k="p0"');
      [lead[r], copy[r]].forEach((b, n) => {
        const x = KC[b], k = r ? '' : ` data-k="kc${n + 1}"`;
        s += `<g class="fx-pz"${k}><rect class="${n ? 'fx-copy' : 'fx-lead'}" x="${x - 28}" y="${y - 11}" width="56" height="22" rx="3"/>`;
        for (let i = 0; i < 4; i++) s += `<rect class="fx-tick" x="${x - 21 + i * 7}" y="${y - 6}" width="3" height="12" rx="1"/>`;
        if (!r) s += `<rect class="fx-new" data-k="kt${n + 1}" x="${x + 7}" y="${y - 6}" width="3" height="12" rx="1"/>`;
        s += '</g>';
      });
    });
    s += `<rect class="fx-lead" x="${KX}" y="320" width="24" height="14" rx="2"/>${tx(KX + 32, 332, 'leader', 'fx-lab')}
      <rect class="fx-copy" x="${KX + 104}" y="320" width="24" height="14" rx="2"/>${tx(KX + 136, 332, 'copie', 'fx-lab')}</g>`;
    c += conn('c_ks', `M470 ${Y}H519`, 'c_ks');

    // Spark : 2 workers ; la mesure est lue par le worker 1 puis comptée dans 5 fenêtres glissantes
    s += `<g data-u="spark">${tx(SX, 126, 'Structured Streaming', 'fx-name')}${tx(SX, 147, '2 workers, fenêtres de 5 min', 'fx-role')}
      <rect class="fx-frame" x="${SX}" y="158" width="200" height="266" rx="10"/>
      ${row(SX + 8, Y, 184)}${tx(SX + 18, Y + 5.5, 'worker 1', 'fx-lab')}
      ${row(SX + 8, Y + 38, 184)}${tx(SX + 18, Y + 43.5, 'worker 2', 'fx-lab')}
      <g data-k="w1" class="fx-w1 fx-pz"><rect x="634" y="${Y - 11}" width="62" height="22" rx="3"/>${tx(665, Y + 5.5, '4,216', 'fx-mono', mid + ' data-t="val"')}</g>
      <path data-k="ck1" class="fx-ck" pathLength="1" d="M607 ${Y + .5}l4.5 4.5 8.5-9"/>`;
    for (let k = 0; k < 5; k++) {
      const x = X0 + k * MIN, y = 298 + k * 24;
      s += `<g data-k="bar${k}" class="fx-bar"><rect x="${x}" y="${y}" width="${5 * MIN}" height="20" rx="3"/>${tx(x + 6, y + 15, '17:2' + k, 'fx-mono', ` data-t="b${k}"`)}</g>`;
    }
    s += `<rect data-k="band" class="fx-band" x="${X0 + 4 * MIN}" y="294" width="${MIN}" height="124"/>
      ${tx(X0 + 4.5 * MIN, 288, '17:24', 'fx-mono fx-bandl', mid + ' data-k="band" data-t="bl"')}</g>`;

    // Spark → HDFS (entre par le nœud 1, qui copie vers le nœud 2) et → Cassandra (deux répliques en parallèle)
    c += conn('c_sh', `M712 ${Y}H724Q732 ${Y} 732 ${Y - 8}V112Q732 104 740 104H759`, 'c_sh');
    c += conn('c_sc', `M712 ${Y}H724Q732 ${Y} 732 ${Y + 8}V327Q732 335 740 335H751`, 'c_sc');

    // HDFS : 3 DataNodes ; chaque bloc en 2 copies sur deux nœuds différents
    s += `<g data-u="hdfs">${tx(HX, 22, 'HDFS', 'fx-name')}${tx(HX, 43, '3 DataNodes, 2 copies', 'fx-role')}
      <rect class="fx-frame" x="${HX}" y="54" width="210" height="150" rx="10"/>
      ${tx(HC[0], 77, 'mesure', 'fx-lab', mid)}${tx(HC[1], 77, 'reprise', 'fx-lab', mid)}
      ${HR.map((y, n) => row(HX + 8, y, 194) + tx(HX + 18, y + 5.5, 'nœud ' + (n + 1), 'fx-lab')).join('')}
      ${[['hm1', 0, 0], ['hm2', 0, 1], ['hr2', 1, 1], ['hr3', 1, 2]].map(([k, c, r]) =>
        `<rect data-k="${k}" class="fx-blk fx-pz" x="${HC[c] - 18}" y="${HR[r] - 10}" width="36" height="20" rx="3"/>`).join('')}</g>`;

    // Cassandra : 2 nœuds, RF 2 ; les 5 lignes de windows_by_day
    s += `<g data-u="cass">${tx(HX, 236, 'Cassandra', 'fx-name')}${tx(HX, 257, '2 nœuds, RF 2', 'fx-role')}
      <rect class="fx-frame" x="${HX}" y="268" width="210" height="110" rx="10"/>
      ${tx(950, 291, 'windows_by_day', 'fx-mono fx-ter', end)}`;
    CR.forEach((y, n) => {
      s += row(HX + 8, y, 194) + tx(HX + 18, y + 5.5, 'nœud ' + (n + 1), 'fx-lab');
      for (let i = 0; i < 5; i++) s += `<rect data-k="cs${i}" class="fx-blk fx-pz" x="${840 + i * 23}" y="${y - 9}" width="18" height="18" rx="3"/>`;
    });
    s += '</g>';

    // Batch de référence (secondaire, en pointillé) : relit HDFS, compare avec Cassandra
    c += conn('c_hb', 'M962 129H1044Q1052 129 1052 137V149', 'c_hb', ' fx-dash');
    c += conn('c_cb', 'M962 323H1044Q1052 323 1052 315V271', 'c_cb', ' fx-dash');
    s += `<g data-u="batch"><rect data-k="batch" class="fx-batch" x="986" y="150" width="133" height="120" rx="6"/>
      ${tx(1000, 176, 'Batch de', 'fx-name fx-sec')}${tx(1000, 198, 'référence', 'fx-name fx-sec')}
      ${tx(1000, 222, 'relit, compare', 'fx-role')}<path class="fx-sep" d="M1000 236H1105"/>
      <path data-k="ck2" class="fx-ck" pathLength="1" d="M1000 255.5l4.5 4.5 8.5-9"/>
      ${tx(1019, 261, 'identiques', 'fx-ident', ' data-k="ident"')}</g>`;

    // Particules : la mesure suivie, sa copie, et le flux continu de l'étape 8
    const d = (r, k) => `<g class="fx-dot" data-${k}><circle r="${r * 2}" class="fx-halo"/><circle r="${r}" class="fx-core"/></g>`;
    s += c + `<g class="fx-flow">${'<circle r="4.5" class="fx-fd"/>'.repeat(16)}</g>${d(5.5, 'dot')}${d(4.5, 'dot2')}`;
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

  function plan() {
    const segs = [], evs = [];
    const add = (id, t) => { const d = Math.max(170, inks[id].L / .3); segs.push({ id, t, d }); return t + d; };
    evs.push([0, 'file']);
    let t = add('c_fp', 0); evs.push([t, 'prod']);
    t = add('c_pk', t + 90); evs.push([t, 'kafka']);
    t = add('c_ks', t + 220); evs.push([t, 'spark']);
    const a = add('c_sh', t + 140), b = add('c_sc', t + 140);
    evs.push([a, 'hdfs'], [b, 'cass']);
    return { segs, evs, total: Math.max(a, b) };
  }

  function fire(ev, j) {
    if (ev === 'file') {
      [0, 1, 2].forEach(r => { T('r' + r + 't').textContent = hhmm(j + r); T('r' + r + 'v').textContent = kw(j + r); });
    } else if (ev === 'prod') T('id').textContent = eid(j);
    else if (ev === 'kafka') { pulse('kc1'); pulse('kc2', 1.3, 160); }
    else if (ev === 'spark') {
      T('val').textContent = kw(j); pulse('w1', 1.12);
      T('bl').textContent = hhmm(j);
      for (let k = 0; k < 5; k++) T('b' + k).textContent = hhmm(j - 4 + k);
    } else if (ev === 'hdfs') {
      pulse('hm1'); pulse('hm2', 1.3, 140);
      if (j % 4 === 0) { pulse('hr2', 1.3, 200); pulse('hr3', 1.3, 340); }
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
