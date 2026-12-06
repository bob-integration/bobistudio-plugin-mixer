// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2026 BOBI SAS, France
// Auteur : Cyril Mazouer, pour le compte de BOBI SAS
// Distribué sous licence GNU GPL v3 (ou ultérieure) ; voir le fichier LICENSE.

// Mélangeur — UI de contrôle embarquée (plugin). Montée par le shell Traitements via
// window.MXLPlugins.mixer.mount(el, vmid, ctx). Contrôle via le proxy plugin générique
// /api/containers/<vmid>/plugin/* (endpoints déclarés au manifeste ; /state et
// /preview.png en lecture via read_endpoints). ATEM appelle :8082 directement — inchangé.
'use strict';
window.MXLPlugins = window.MXLPlugins || {};
window.MXLPlugins.mixer = (function () {
    let EL = null, VMID = null, TOAST = () => {};
    let state = null, errorMsg = null;
    let tbarCtl = null;   // T-barre du catalogue (BobiControls.create('tbar')), recréée à chaque rendu complet
    let lastTransition = null, lastPgm = null, lastPvw = null;
    let mixSendPending = false, mixLatestAlpha = null;
    // Réglage de volet (0.23.44) : forme, angle, centre, symétrie, répétition, sens, douceur, bordure.
    const WIPE_DEF={direction:'linear', angle:0, center_x:0.5, center_y:0.5, symmetry:false, repeat:1, reverse:false,
                    alternate:false, softness:0.10, border_width:0, border_color:'#ffffff', border_soft_in:0, border_soft_out:0};
    let preset = { mode:"dissolve", wipe:Object.assign({}, WIPE_DEF), composite:null };
    let wipeKnobs = {}, wipeEditUntil = 0, wipePostTimer = null;
    // Keyers amont (0.23.14) : `keyers[i]` = réglages et état du keyer i+1 tels que /state les publie.
    // `keyer` = le keyer 1 (bouton KEYER TOGGLE, forme d'avant 0.23.14).
    let keyers = [defaultKeyer()];
    let keyer = keyers[0];
    let targets = {bgd:true, keyers:[false]};
    // DSK (0.23.52) : `dsks[j]` = le DSK j+1 tel que /state le publie (`dsks`) ; `layers` = keyers puis
    // DSK — le panneau de réglages adresse une COUCHE par son rang dans cette liste (i < keyers.length :
    // un keyer, sinon le DSK i − keyers.length). `dskEngine` : le moteur publie `dsks` ; sinon (moteur
    // d'avant 0.23.52) l'ancien habillage, une bascule seule.
    let dsks = [], layers = [], dskEngine = false, sideDsk = 0;
    let dskEnabled = false;
    let dskPreviewTimer = null, dskPreviewBusy = false, dskPreviewObjUrl = null;
    let pollTimer = null;
    let eventsAbort = null, eventsRetry = null;
    // Onglet affiché : exploitation (bus, T-bar) ou mise en place des délais. Préférence locale
    // du poste, jamais une donnée partagée.
    let view = 'ops';
    try { const v=localStorage.getItem('mx-view'); view = (v==='delays'||v==='settings') ? v : 'ops'; } catch (_) {}
    let prevTiming = null;   // instantané précédent de inputs_timing → taux de replis récent
    // Panneau latéral de réglages (0.23.16) : ouvert/fermé et keyer choisi, préférences du POSTE.
    let sideOpen = false, sideKeyer = 0;
    // Panneau OUVERT par défaut (demande de l'utilisateur, 0.23.17) : fermé seulement si ce poste l'a fermé.
    sideOpen = true;
    let sideSec = 'keyers';
    try { sideSec = localStorage.getItem('mx-side-sec') || 'keyers'; } catch (_) {}
    try { sideOpen = localStorage.getItem('mx-side-open') !== '0'; } catch (_) {}
    try { sideKeyer = Math.max(0, parseInt(localStorage.getItem('mx-side-k') || '0', 10) || 0); } catch (_) {}
    // Rangées de sources par keyer affichées au pupitre : {"<i>": {fill, key}}, par poste ET par
    // mélangeur (SCOPE = identité d'instance si le shell la donne, sinon le vmid). Masquées par défaut.
    let SCOPE = null, rowPrefs = {};
    let legacyEngine = false, lastTypes = '', lastPresets = '';
    let kfSigLast = '';                // automatique selon la source (0.23.78), cf. kfSig
    // Cadence CONFIGURÉE du mélangeur (`frame_rate` de /state, 0.23.19) : les durées s'affichent et se
    // saisissent en secondes:images. 0 = moteur plus ancien → millisecondes, comme avant.
    let frameRate = 0, autoTypeOk = false;
    // Types de keyer que le moteur DÉPLOYÉ connaît (caps.keyer_types) : un moteur d'avant 0.23.22
    // refuserait chroma et motif — on ne les propose pas plutôt que de récolter un 400.
    let engineKeyerTypes = null, keyColorAssumed = false;
    // ── TALLY : trois réglages qui vivent ICI, pas au panneau ⚙ ─────────────
    // `tally_emit`, `tally_force` et `tally_level_base` ne sont lus QUE par le service TSL de
    // l'orchestrateur, à partir de `deploy_config` — le conteneur ne les voit jamais. Ils sont
    // donc `redeploiement: false` : les changer n'interrompt pas le flux. Et ils sont
    // `scope: "user"`, donc ils ne s'affichent plus qu'ici.
    // ⚠ Leur vérité est le CONFIG PERSISTÉ, pas `/state` : le conteneur répondrait la photo de
    // son déploiement, qui pour ces trois clés n'est jamais rafraîchie.
    let tallyCfg = null;          // {tally_emit, tally_force, tally_level_base} — null = pas lu
    let tallyNiveaux = null;      // [{value, label}] du site — null = pas lu
    let tallyCtl = null;          // instance du contrôle de catalogue
    const tallyEnVol = new Set(); // clés dont l'écriture n'est pas revenue
    const tallyTimers = {};
    const tallyPending = {};      // {key: {valeur, vmid}} — a write still in its 400 ms window (0.23.81)
    // ── ASSISTANT DE CONFIGURATION (0.23.56) ─────────────────────────────────────────────────────
    // wizard.js (manifeste ui.wizard_js), chargé à la demande. Ouvert à la PREMIÈRE OUVERTURE d'un
    // mélangeur neuf (`setup_pending`, posé par le formulaire de création) pour qui peut déployer ;
    // les autres voient « en attente de configuration ». Un mélangeur sans ce marqueur (déployé avant)
    // est configuré : ni ouverture automatique ni bandeau, l'assistant reste au ⚙ → Assistant.
    let setupPending = false, setupParams = null, setupHost = '', wizRoot = null, wizApi = null, wizLoadP = null, setupBanner = null;
    // ── PLUSIEURS M/E (0.23.76, étape 2 ; décisions de Cyril du 28/11) ──────────────────────────────
    // Le moteur porte 1 à 4 M/E (/state.n_mes, /state.mes[]). Le PUPITRE COMPLET (bus, keyers, T-barre,
    // transition, panneau de réglages) vise UN M/E, `meCur` : la page lui donne la vue de ce M/E
    // (meView : les champs du M/E à la place de ceux du M/E 1) et chaque geste porte `me` (meBody).
    // Les autres M/E : jusqu'à 2, un BANC COMPACT empilé dans l'ordre du signal (M/E 2 en haut, M/E 1
    // dessous) — bus PGM/PVW paginés, transition suivante, keyers à l'antenne, LIÉ, AUTO, CUT ; au-delà,
    // des ONGLETS qui gardent l'état d'antenne de chaque M/E. 1 M/E : rien de tout ça, page inchangée.
    // Sources : les entrées, puis « M/E k » des autres M/E ; celles qui fermeraient une boucle sont
    // grisées (aria-disabled) et le moteur les refuse au clic (409 me_cycle, message affiché).
    let nMes=1, meCur=1, meRaw=null, mePages={}, meSel=null;

    /* i18n (catalogue plugin.mixer.*). Même contrat que le `tr` local plus bas, hissé au niveau du
     * module pour servir partout : clé non résolue → on garde le français passé en 2e argument. */
    const T = (k, repli) => {
        const v = window.t ? window.t(k) : k;
        return (v && v !== k) ? v : (repli !== undefined ? repli : k);
    };

    const esc = s => String(s==null?'':s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
    const $ = sel => EL ? EL.querySelector(sel) : null;
    const $all = sel => EL ? EL.querySelectorAll(sel) : [];

    function showError(m){errorMsg=m; renderError();}
    function clearError(){errorMsg=null; renderError();}
    function renderError(){
        const s=$('#mx-error-slot'); if(!s) return;
        s.innerHTML=errorMsg?`<div class="mx-error" role="alert"><span>⚠ ${esc(errorMsg)}</span>
            <button type="button" aria-label="${esc(T('plugin.mixer.close_error','Fermer'))}" onclick="__mx.clearError()">✕</button></div>`:'';
    }
    function userIsEditing(){
        const ae=document.activeElement; if(!ae) return false;
        return EL&&EL.contains(ae)&&['INPUT','SELECT','TEXTAREA'].includes(ae.tagName);
    }

    // ─── DSK preview ──────────────────────────────────────
    function dskPreviewStop(){
        if(dskPreviewTimer){clearInterval(dskPreviewTimer); dskPreviewTimer=null;}
        if(dskPreviewObjUrl){URL.revokeObjectURL(dskPreviewObjUrl); dskPreviewObjUrl=null;}
        dskPreviewBusy=false;
    }
    // Aperçu d'une page web (0.23.52 : de la couche affichée — keyer ou DSK de type web, `data-preview`
    // = son chemin d'aperçu ; l'ancien habillage = preview.png). Une image VISIBLE à la fois.
    function previewImg(){
        const all=Array.from($all('img[data-preview]')||[]);
        return all.find(im=>!(im.closest&&im.closest('[hidden]')))||$('#mx-dsk-preview-img');
    }
    async function dskPreviewTick(){
        if(dskPreviewBusy||VMID==null) return;
        const img=previewImg(); if(!img){dskPreviewStop(); return;}
        const src=(img.dataset&&img.dataset.preview)||'preview.png';
        dskPreviewBusy=true;
        try {
            const r=await fetch(`/api/containers/${VMID}/plugin/${src}`,{cache:'no-store'});
            if(r.ok && r.status!==204){
                const blob=await r.blob(), url=URL.createObjectURL(blob);
                img.src=url;
                if(dskPreviewObjUrl) URL.revokeObjectURL(dskPreviewObjUrl);
                dskPreviewObjUrl=url;
            }
        } catch(_){}
        finally{dskPreviewBusy=false;}
    }
    function dskPreviewStart(){
        dskPreviewStop(); if(VMID==null||!previewImg()) return;
        dskPreviewTick(); dskPreviewTimer=setInterval(dskPreviewTick,200);
    }

    // ─── SVGs / HTML bits ─────────────────────────────────
    // Cibles : le fond et chaque keyer (« KEY » seul quand il n'y en a qu'un, comme avant 0.23.14).
    function targetTypes(){
        const n=Math.max(1,keyers.length);
        return [{key:'bgd',label:'BGD'}].concat(Array.from({length:n},(_,i)=>({key:'k'+i,label:n===1?'KEY':'KEY '+(i+1)})));
    }
    const MX_MODE_TYPES=[{key:'dissolve',label:'Dissolve'},{key:'additif',label:'Additif'},{key:'wipe',label:'Wipe'}];
    // Formes de volet (0.23.44). Horizontal, vertical et diagonal sont des volets LINÉAIRES à angle
    // prédéfini : au fond et au motif, l'icône pose « linear » + l'angle ; à l'AUTO d'un keyer (sans
    // angle propre) le nom est envoyé tel quel.
    const MX_LEGACY_ANGLES={horizontal:0, vertical:90, diagonal:45};
    const MX_WIPE_TYPES=[{key:'horizontal',label:T('plugin.mixer.wipe_horizontal','Horizontal')},{key:'vertical',label:T('plugin.mixer.wipe_vertical','Vertical')},
        {key:'diagonal',label:T('plugin.mixer.wipe_diagonal','Diagonal')},{key:'iris',label:T('plugin.mixer.wipe_iris','Iris')},
        {key:'box',label:T('plugin.mixer.wipe_box','Boîte')},{key:'diamond',label:T('plugin.mixer.wipe_diamond','Losange')},
        {key:'star',label:T('plugin.mixer.wipe_star','Étoile')},{key:'heart',label:T('plugin.mixer.wipe_heart','Cœur')},
        {key:'clock',label:T('plugin.mixer.wipe_clock','Horloge')}];
    // Icône allumée : la forme, ou — pour un linéaire — le nom dont l'angle prédéfini est l'angle courant.
    function shapeOn(key,dir,ang){
        if(key in MX_LEGACY_ANGLES) return dir===key||(dir==='linear'&&Math.abs((+ang||0)-MX_LEGACY_ANGLES[key])<0.01);
        return dir===key;
    }

    // Pictogrammes des formes (0.23.47) : touche `.ctl-shape` du CATALOGUE, tracés en deux teintes du
    // thème (ctl-shape__a le fond, ctl-shape__b la forme) — plus aucune couleur en dur.
    function wipeIconSvg(k){
        const B='class="ctl-shape__b"';
        const inner={horizontal:`<rect x="0" y="0" width="12" height="24" ${B}/>`,
            vertical:`<rect x="0" y="0" width="24" height="12" ${B}/>`,
            diagonal:`<polygon points="0,0 24,0 0,24" ${B}/>`,
            iris:`<circle cx="12" cy="12" r="7" ${B}/>`,
            box:`<rect x="5" y="7" width="14" height="10" ${B}/>`,
            heart:`<path ${B} d="M12 20 C 8.2 17 3.5 13.8 3.5 9 C 3.5 6.4 5.5 4.6 8 4.6 C 9.7 4.6 11.2 5.6 12 7.2 C 12.8 5.6 14.3 4.6 16 4.6 C 18.5 4.6 20.5 6.4 20.5 9 C 20.5 13.8 15.8 17 12 20 Z"/>`,
            diamond:`<polygon points="12,4 20,12 12,20 4,12" ${B}/>`,
            star:`<polygon points="12,3.5 14.1,9.1 20.1,9.4 15.4,13.1 17,18.9 12,15.6 7,18.9 8.6,13.1 3.9,9.4 9.9,9.1" ${B}/>`,
            clock:`<path d="M12 12 L12 3 A9 9 0 0 1 20.6 14.8 Z" ${B}/>`};
        return `<svg viewBox="0 0 24 24" aria-hidden="true"><rect width="24" height="24" class="ctl-shape__a"/>${inner[k]||''}</svg>`;
    }
    function wipeIconsHtml(){
        return `<div class="ctl-shape-row" role="radiogroup" aria-label="${esc(T('plugin.mixer.wipe_type_aria','Forme du volet'))}">
            ${MX_WIPE_TYPES.map(w=>{ const on=!preset.composite&&shapeOn(w.key,preset.wipe.direction,preset.wipe.angle); return `<button type="button" class="ctl-shape" data-direction="${w.key}"
                role="radio" aria-checked="${on?'true':'false'}" aria-label="${esc(w.label)}" title="${esc(w.label)}"
                onclick="__mx.wipeIconClick('${w.key}')">${wipeIconSvg(w.key)}</button>`; }).join('')}</div>`;
    }
    // Sens du volet (0.23.20) : NORM, N/R (s'inverse de lui-même après chaque volet) ou REV — les
    // trois touches d'un pupitre. En N/R, la touche dit le sens du PROCHAIN volet (N ou R).
    // 2026-10-29 (0.23.43) : touches À VOYANT du catalogue (`ctl-push--led` + `ctl-led`) — la
    // variante `--small` seule n'a aucun état allumé, la touche choisie ne s'allumait donc pas. Et
    // le « · N » / « · R » ajouté à côté disparaît : c'est la LETTRE du prochain sens, dans « N/R »
    // même, qui est allumée (`ctl-push__alt.on`), l'autre atténuée.
    function dirMode(rev,alt){ return alt?'nr':(rev?'rev':'norm'); }
    function nrLabel(rev,alt){
        if(!alt) return 'N/R';
        return `<span class="ctl-push__alt${rev?'':' on'}">N</span>/<span class="ctl-push__alt${rev?' on':''}">R</span>`;
    }
    function dirModesHtml(rev,alt,attrs){
        const cur=dirMode(rev,alt);
        return `<div class="mx-modes mx-dirmodes" role="radiogroup" aria-label="${esc(T('plugin.mixer.wipe_dir','Sens du volet'))}">${
            [['norm','NORM'],['nr','N/R'],['rev','REV']].map(([m,l])=>`<button type="button" class="ctl-push ctl-push--small ctl-push--led" ${attrs(m)}
                role="radio" aria-checked="${cur===m?'true':'false'}" aria-pressed="${cur===m?'true':'false'}"${
                m==='nr'&&alt?` aria-label="${esc(T('plugin.mixer.dir_nr_next','N/R, prochain volet : {d}').replace('{d}',rev?'R':'N'))}"`:''}
                title="${esc(T('plugin.mixer.dir_'+m,{norm:'Toujours dans le sens normal',nr:'Le sens s\'inverse après chaque volet',rev:'Toujours dans le sens inverse'}[m]))}"><span class="ctl-led"></span>${
                m==='nr'?nrLabel(rev,alt):l}</button>`).join('')}</div>`;
    }
    // T-barre : composant du CATALOGUE (geste, clavier, fin de course, animation) ; le mélangeur ne
    // fait que la relier à l'état du moteur (tbarSyncWithState) et envoyer /mix.
    function tbarHtml(){ return `<div class="mx-tbar ctl-tbar" id="mx-tbar"></div>`; }
    function tbarMount(){
        if(tbarCtl){ try{ tbarCtl.destroy(); }catch(_){} tbarCtl=null; }
        const el=$('#mx-tbar'); if(!el||!window.BobiControls) return;
        tbarCtl=window.BobiControls.create('tbar', el, {label:T('plugin.mixer.tbar_aria','T-Bar de transition')});
        tbarCtl.on('input', a=>sendMix(a));
        tbarCtl.on('change', a=>sendMix(a));
    }

    // ─── Pupitre devant, réglages à côté (0.23.16) ───────────────
    // Vue Exploitation = le PUPITRE : bus BGD A / BGD B, rangées de sources des keyers (au choix,
    // par poste), une ligne compacte par keyer, T-bar, transition, CUT/AUTO. Tous les réglages
    // détaillés (keyer choisi, transition, habillage, tally, sauvegardes) vivent dans un PANNEAU
    // LATÉRAL droit, repliable ; à l'étroit (iPad portrait) il passe par-dessus le pupitre et se
    // ferme d'un geste (croix, voile, glissement vers la droite, Échap).
    // Touches de bus : modèle « pupitre » de la famille partagée (ctl-bus ctl-bus--panel).
    function busKeyHtml(bus, i, on, wired, label, aria, action, extra){
        return `<button type="button" class="ctl-bus ctl-bus--panel mx-slot-btn${wired?'':' ctl-bus--unwired'}" data-bus="${bus}" data-idx="${i}"${extra||''}
            role="radio" aria-checked="${on?'true':'false'}" aria-label="${esc(aria)}" onclick="${action}"><span class="ctl-bus-cap">#${i+1}<small>${esc(label)}</small></span></button>`;
    }
    // ─── Rangées de SOURCES paginées (0.23.66, décision de Cyril du 31/10) ─────────────────────────
    // Touches à taille FIXE (catalogue). On compte ce qui tient dans la rangée (busFit) ; si toutes les
    // entrées tiennent, pas de SHIFT. Sinon n−1 entrées + SHIFT (touche du catalogue, au bout), qui
    // passe aux n−1 suivantes — verrouillé, il boucle sur les pages s'il y en a plus de deux, et son
    // libellé dit la page affichée (« 9-16 »). UNE page pour toutes les rangées (BGD A, BGD B, keyers) :
    // les colonnes restent alignées. Recalculé au redimensionnement (ResizeObserver), page gardée
    // valide. SHIFT D'ÉCRAN seulement : rien à voir avec le Shift du pupitre ATEM.
    let busCap=Infinity, busPage=0, busRO=null;
    // Touches qui tiennent dans `width` px (touche `keyW`, écart `gap`) ; Infinity = mesure impossible.
    function busFit(width,keyW,gap){
        if(!(width>0)||!(keyW>0)) return Infinity;
        return Math.max(1,Math.floor((width+(gap||0))/(keyW+(gap||0))));
    }
    // Disposition de `n` entrées pour `cap` touches visibles à la page `page` (ramenée dans les bornes).
    function busLayout(n,cap,page){
        if(!(cap<n)) return {per:n, pages:1, page:0, start:0, end:n, shift:false};
        const per=Math.max(1,cap-1), pages=Math.ceil(n/per), p=(((page|0)%pages)+pages)%pages;
        return {per, pages, page:p, start:p*per, end:Math.min(n,(p+1)*per), shift:true};
    }
    function busN(s){ return (s&&(s.n_inputs||(s.inputs?s.inputs.length:0)))|0; }
    // Sources d'une rangée (0.23.76) : les entrées (v = numéro depuis 0), puis le programme des AUTRES
    // M/E (v = "me<k>"). 1 M/E : les entrées seules — rangées identiques à 0.23.75.
    function meOthers(me){ const o=[]; for(let k=1;k<=nMes;k++) if(k!==me) o.push(k); return nMes>1?o:[]; }
    function srcItems(s,me){
        const out=Array.from({length:busN(s)},(_,i)=>({v:i}));
        meOthers(me).forEach(k=>out.push({v:'me'+k, me:k}));
        return out;
    }
    function busTotal(s,me){ return busN(s)+meOthers(me==null?meCur:me).length; }
    function srcIdx(items,sel){ if(typeof sel==='string'){ const j=items.findIndex(x=>x.v===sel); return j<0?null:j; } return sel; }
    const jsv=v=>typeof v==='string'?`'${v.replace(/[^a-z0-9]/gi,'')}'`:String(v|0);
    const meOf=v=>{ const m=/^me(\d)$/.exec(String(v==null?'':v)); return m?parseInt(m[1],10):0; };
    // Nom court d'une source publiée : « #3 » pour une entrée, « M/E 2 » pour un programme.
    // Black (0.23.81 in the interface, engine 0.23.77): a link or a table can put "black" on a bus or a layer.
    const isBlack=v=>v==='black';
    function srcName(v){ const k=meOf(v); return k?'M/E '+k:isBlack(v)?T('plugin.mixer.src_black','Noir'):(Number.isInteger(v)?'#'+(v+1):'—'); }
    // Document d'un M/E dans /state brut (M/E 1 : `mes[0]`, ou le /state lui-même à 1 M/E).
    function meDoc(k){ const r=meRaw; if(!r) return null; return (Array.isArray(r.mes)&&r.mes[k-1])||(k===1?r:null); }
    // Arêtes du graphe des ré-entrées, comme le moteur (_me_srcs) : bus, deux côtés d'une transition ou
    // de la T-barre, fill et key de chaque keyer (et des DSK pour le M/E 1).
    function meEdges(k){
        const d=meDoc(k); if(!d) return [];
        const out=[d.pgm,d.pvw];
        [d.transition,d.manual_mix&&d.manual_mix.bgd].forEach(t=>{ if(t){ out.push(t.from_idx,t.to_idx); } });
        (d.keyers||[]).concat(k===1&&meRaw&&Array.isArray(meRaw.dsks)?meRaw.dsks:[]).forEach(x=>{ if(x){ out.push(x.input,x.key_input); } });
        return out.map(meOf).filter(Boolean);
    }
    // M/E dont le programme, choisi sur le M/E `me`, fermerait une boucle : lui-même, et tout M/E qui
    // lit déjà `me` (directement ou à travers d'autres). Même règle que le moteur (_me_would_loop).
    function meLoopSet(me){
        const bad=new Set();
        for(let j=1;j<=nMes;j++){
            if(j===me){ bad.add(j); continue; }
            const seen=new Set(), todo=[j];
            while(todo.length){ const x=todo.pop(); if(seen.has(x)) continue; seen.add(x); if(x===me){ bad.add(j); break; } meEdges(x).forEach(y=>todo.push(y)); }
        }
        return bad;
    }
    // Touche « M/E k » (ré-entrée) : variante du catalogue `ctl-bus--reentry` ; grisée (`aria-disabled`)
    // si elle fermerait une boucle — toujours cliquable : le moteur refuse et la page dit pourquoi.
    function meKeyHtml(bus, it, on, blocked, action, extra){
        const d=meDoc(it.me), sub=d?srcName(d.pgm):'';
        const aria=T('plugin.mixer.bus_me_aria','{bus} : programme du M/E {k}').replace('{bus}', bus==='pgm'?'BGD A':bus==='pvw'?'BGD B':String(bus)).replace('{k}', it.me)
            +(blocked?' — '+T('plugin.mixer.me_loop_tip','fermerait une boucle entre M/E'):'');
        return `<button type="button" class="ctl-bus ctl-bus--panel ctl-bus--reentry mx-me-src" data-bus="${bus}" data-src="${it.v}"${extra||''}${blocked?' aria-disabled="true"':''}
            role="radio" aria-checked="${on?'true':'false'}" aria-label="${esc(aria)}" title="${esc(aria)}" onclick="${action}"><span class="ctl-bus-cap">M/E ${it.me}<small>${esc(sub)}</small></span></button>`;
    }
    // Les rangées de sources de l'état `s` : BGD A, BGD B, puis les rangées de keyers affichées.
    function srcRowsOf(s){
        const inputs=s.inputs||[], unw=T('plugin.mixer.unwired','non câblé'), BL={pgm:'BGD A',pvw:'BGD B'};
        const items=srcItems(s,meCur), loops=nMes>1?meLoopSet(meCur):null;
        const rows=['pgm','pvw'].map(bus=>{ const sel=bus==='pgm'?s.pgm:s.pvw;
            return {id:'mx-bus-'+bus, bus, sel, selIdx:srcIdx(items,sel), tag:BL[bus], labelId:'mx-'+bus+'-label', busId:`me${meCur}.${bus}`,
                key:i=>{ const it=items[i];
                    if(it.me) return meKeyHtml(bus,it,sel===it.v,loops.has(it.me),bus==='pgm'?`__mx.clickPgm(${jsv(it.v)})`:`__mx.clickPvw(${jsv(it.v)})`);
                    return busKeyHtml(bus,i,sel===i,!!inputs[i],inputs[i]||unw,
                    T('plugin.mixer.bus_input_aria','{bus} entrée #{i}').replace('{bus}', BL[bus]).replace('{i}', i),
                    bus==='pgm'?`__mx.clickPgm(${i})`:`__mx.clickPvw(${i})`); }}; });
        keyers.forEach((k,i)=>{
            const p=rowPref(i), lin=k.type==='linear'&&!legacyEngine;
            const add=(field,tag)=>rows.push({id:`mx-kb-${i}-${field}`, bus:'dsk', sel:k[field], selIdx:srcIdx(items,k[field]), tag, labelId:`mx-kr-${i}-${field}`,
                busId:`me${meCur}.k${i+1}.${field==='input'?'fill':'key'}`,
                key:j=>{ const it=items[j], ex=` data-kr="${i}" data-field="${field}"`;
                    if(it.me) return meKeyHtml('dsk',it,k[field]===it.v,loops.has(it.me),`__mx.keyerRowPick(${i},'${field}',${jsv(it.v)})`,ex);
                    return busKeyHtml('dsk',j,k[field]===j,!!inputs[j],inputs[j]||unw,
                    tag+' #'+(j+1),`__mx.keyerRowPick(${i},'${field}',${j})`,ex); }});
            if(p.fill) add('input', (lin?T('plugin.mixer.k_row_fill','K{n} FILL'):T('plugin.mixer.k_row_src','K{n} SRC')).replace('{n}',i+1));
            if(p.key&&lin) add('key_input', T('plugin.mixer.k_row_key','K{n} KEY').replace('{n}',i+1));
        });
        return rows;
    }
    // Touches d'une rangée à la page courante, et SHIFT au bout s'il le faut. L'entrée choisie sur la
    // rangée (PGM, PVW, source du keyer) tombée sur une page masquée teinte le SHIFT (ctl-bus--hint).
    function srcKeysHtml(row,n,page){
        const L=busLayout(n,busCap,page==null?busPage:page);
        let h='';
        for(let i=L.start;i<L.end;i++) h+=row.key(i);
        h=`<span class="mx-bus-keys" role="radiogroup" aria-labelledby="${row.labelId}">${h}</span>`;
        if(!L.shift) return h;
        const range=(L.start+1)+'-'+L.end, sel=row.selIdx!==undefined?row.selIdx:row.sel, hidden=Number.isInteger(sel)&&sel>=0&&sel<n&&(sel<L.start||sel>=L.end);
        const aria=T('plugin.mixer.shift_aria','SHIFT : entrées {r} affichées, toucher pour la page suivante').replace('{r}',range)
            +(hidden?' — '+(typeof row.sel==='string'?T('plugin.mixer.shift_hidden_me','{n} choisie sur une autre page').replace('{n}',srcName(row.sel))
                :T('plugin.mixer.shift_hidden','#{n} choisie sur une autre page').replace('{n}',sel+1)):'');
        return h+`<button type="button" class="ctl-bus ctl-bus--panel mx-shift${hidden?' ctl-bus--hint':''}" data-bus="${row.bus}" data-shift="${row.id}"
            aria-pressed="${L.page>0?'true':'false'}" aria-label="${esc(aria)}" title="${esc(aria)}" onclick="${row.shift||'__mx.busShift()'}"><span class="ctl-bus-cap">${
            esc(T('plugin.mixer.shift','SHIFT'))}<small>${range}</small></span></button>`;
    }
    function busRowHtml(row,n){
        return `<div class="mx-bus-row"><span class="ctl-bus-lab ctl-bus-lab--tag" data-bus="${row.bus}" id="${row.labelId}">${esc(row.tag)}</span>${lkEngine?linkSlotHtml(row.busId):''}
            <div class="mx-bus-btns" id="${row.id}">${srcKeysHtml(row,n)}</div></div>`;
    }
    // Redessine les touches des rangées de sources (page, sélection, libellés) sans refaire la page —
    // et seulement celles qui ont changé : un rendu sous le doigt perdrait l'appui.
    function busRowsRender(s){
        s=s||state; if(!s) return;
        const n=busTotal(s);
        srcRowsOf(s).forEach(row=>{
            const el=$('#'+row.id); if(!el) return;
            const h=srcKeysHtml(row,n);
            if(el._mxKeys!==h){ el.innerHTML=h; el._mxKeys=h; }
        });
        auxRowsRender(s);
    }
    // ─── AUX (0.23.83, Cyril 06/12 — « Il peut tout prendre ») ─────────────────────────────────────
    // Zone REPLIABLE « Aux » au-dessus des bus (préférence du poste) : une rangée par Aux — son repère
    // et son nom, puis ses sources dans l'ordre du pupitre : entrées | programmes des M/E (ré-entrée, en
    // tirets) | sorties programme | Noir ; la puce LIEN s'il suit un bus. Un appui = une coupe, sur la
    // même image. Touches de taille fixe, SHIFT de la rangée au-delà (sa page à elle).
    let auxOpen=true, auxPages={};
    try { auxOpen=localStorage.getItem('mx-aux-open')!=='0'; } catch (_) {}
    function auxList(s){ return (s&&Array.isArray(s.auxes))?s.auxes:[]; }
    function auxItems(s){
        const out=Array.from({length:busN(s)},(_,i)=>({v:i, kind:'input'}));
        if(nMes>1) for(let k=1;k<=nMes;k++) out.push({v:'me'+k, me:k, kind:'me'});
        (Array.isArray(s.outputs)?s.outputs:[]).forEach(o=>out.push({v:'out'+o.id, kind:'output', name:o.name}));
        out.push({v:'black', kind:'black'});
        return out;
    }
    function auxRowsOf(s){
        const items=auxItems(s), inputs=s.inputs||[], unw=T('plugin.mixer.unwired','non câblé');
        return auxList(s).map(a=>{
            const sel=a.source, tag='AUX '+a.id, act=v=>`__mx.auxPick(${a.id},${jsv(v)})`;
            return {id:'mx-aux-'+a.id, bus:'aux', aux:a, sel, selIdx:items.findIndex(it=>String(it.v)===String(sel)), tag,
                labelId:'mx-aux-'+a.id+'-label', busId:'aux'+a.id, n:items.length, shift:`__mx.auxShift(${a.id})`,
                key:i=>{ const it=items[i], on=String(it.v)===String(sel), aria=T('plugin.mixer.aux_src_aria','{a} ← {s}').replace('{a}',tag);
                    if(it.kind==='input') return busKeyHtml('aux',i,on,!!inputs[i],inputs[i]||unw,aria.replace('{s}','#'+(i+1)),act(i));
                    if(it.kind==='me') return meKeyHtml('aux',it,on,false,act(it.v));
                    const cap=it.kind==='black'?T('plugin.mixer.src_black','Noir'):it.name, sub=it.kind==='black'?'':T('plugin.mixer.aux_kind_out','sortie');
                    return `<button type="button" class="ctl-bus ctl-bus--panel" data-bus="aux" data-src="${esc(String(it.v))}" role="radio" aria-checked="${on?'true':'false'}"
                        aria-label="${esc(aria.replace('{s}',cap))}" title="${esc(aria.replace('{s}',cap))}" onclick="${act(it.v)}"><span class="ctl-bus-cap">${esc(cap)}${sub?`<small>${esc(sub)}</small>`:''}</span></button>`; }};
        });
    }
    function auxRowHtml(row){
        return `<div class="mx-bus-row mx-aux-row"><span class="ctl-bus-lab ctl-bus-lab--tag" data-bus="aux" id="${row.labelId}">${esc(row.tag)}</span><span class="mx-aux-name" title="${esc(row.aux.shm||'')}">${esc(row.aux.name)}</span>${lkEngine?linkSlotHtml(row.busId):''}
            <div class="mx-bus-btns" id="${row.id}">${srcKeysHtml(row,row.n,auxPages[row.aux.id]||0)}</div></div>`;
    }
    function auxZoneHtml(s){
        const rows=auxRowsOf(s); if(!rows.length) return '';
        return `<section class="mx-aux-zone" id="mx-aux-zone" aria-label="Aux">
            <button type="button" class="ctl-push ctl-push--small mx-aux-fold" aria-expanded="${auxOpen?'true':'false'}" aria-controls="mx-aux-rows" onclick="__mx.auxFold()">${
                esc(T('plugin.mixer.aux_zone','Aux ({n})').replace('{n}',rows.length))} ${auxOpen?'▾':'▸'}</button>
            <div class="mx-aux-rows" id="mx-aux-rows"${auxOpen?'':' hidden'}>${rows.map(auxRowHtml).join('')}</div></section>`;
    }
    function auxRowsRender(s){
        s=s||state; if(!s) return;
        auxRowsOf(s).forEach(row=>{
            const el=$('#'+row.id); if(!el) return;
            const h=srcKeysHtml(row,row.n,auxPages[row.aux.id]||0);
            if(el._mxKeys!==h){ el.innerHTML=h; el._mxKeys=h; }
        });
    }
    function auxShift(n){
        const row=auxRowsOf(state||{}).find(r=>r.aux.id===n); if(!row) return;
        const L=busLayout(row.n,busCap,auxPages[n]||0); if(!L.shift) return;
        auxPages[n]=(L.page+1)%L.pages; auxRowsRender();
    }
    function auxFold(){
        auxOpen=!auxOpen; try { localStorage.setItem('mx-aux-open', auxOpen?'1':'0'); } catch (_) {}
        const r=$('#mx-aux-rows'); if(r) r.hidden=!auxOpen;
        const b=$('.mx-aux-fold'); if(b&&b.setAttribute){ b.setAttribute('aria-expanded',auxOpen?'true':'false');
            b.textContent=T('plugin.mixer.aux_zone','Aux ({n})').replace('{n}',auxList(state).length)+' '+(auxOpen?'▾':'▸'); }
    }
    async function auxPick(n,v){
        const a=auxList(state).find(x=>x.id===n); if(!a||VMID==null) return;
        a.source=v; auxRowsRender();
        try{
            const r=await fetch(`/api/containers/${VMID}/plugin/aux`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({aux:n, source:v})});
            if(!r.ok){ let j={}; try { j=await r.json(); } catch (_) {} throw new Error(engineErr(j,r.status)); }
            clearError();
        }catch(e){ showError(T('plugin.mixer.aux_err','Aux : {msg}').replace('{msg}', e.message)); fetchState({fullRebuild:false}); }
    }
    // Nouvelle largeur de rangée : combien de touches tiennent ; la page garde sa première entrée visible.
    function busResize(width,keyW,gap){
        const n=busTotal(state), cap=busFit(width,keyW,gap);
        if(cap===busCap) return false;
        const first=busLayout(n,busCap,busPage).start;
        busCap=cap;
        const L=busLayout(n,cap,0);
        busPage=L.shift?Math.floor(first/L.per):0;
        busRowsRender(); meBanksRender();
        return true;
    }
    function busMeasure(){
        const el=$('#mx-bus-pgm'); if(!el) return;
        let keyW=NaN, gap=0;
        try{ const cs=window.getComputedStyle(el); keyW=parseFloat(cs.getPropertyValue('--ctl-bus-panel-w')); gap=parseFloat(cs.columnGap)||0; }catch(_){}
        busResize(el.clientWidth,keyW,gap);
    }
    function busObserve(){
        if(busRO){ try{ busRO.disconnect(); }catch(_){} }
        const el=$('#mx-bus-pgm');
        if(!el||typeof window.ResizeObserver!=='function'){ busRO=null; return; }
        busRO=new window.ResizeObserver(()=>busMeasure());
        busRO.observe(el);
    }
    // SHIFT : page suivante, en boucle (verrouillé : la page reste jusqu'au prochain appui).
    function busShift(){
        const L=busLayout(busTotal(state),busCap,busPage); if(!L.shift) return;
        busPage=(L.page+1)%L.pages;
        busRowsRender();
    }
    // ─── PLUSIEURS M/E (0.23.76) ─────────────────────────────────────────────────────────────────
    // Vue du M/E `k` : le /state brut, avec à la place des champs du M/E 1 ceux du M/E k
    // (bus, transition, T-barre, préréglage, keyers, transition suivante, durée de l'AUTO). Entrées,
    // DSK, sorties, délais restent ceux du mélangeur. 1 M/E, ou M/E 1 : le /state tel quel.
    const ME_FIELDS=['pgm','pvw','transition','transition_targets','manual_mix','preset','keyers','n_keyers','next_targets','default_dissolve_ms'];
    function meView(s,k){
        if(!s||!(s.n_mes>1)||!Array.isArray(s.mes)) return s;
        k=Math.max(1,Math.min(s.n_mes,k|0||1));
        const d=s.mes[k-1]; if(k===1||!d) return s;
        const v=Object.assign({},s); ME_FIELDS.forEach(f=>{ if(f in d) v[f]=d[f]; });
        return v;
    }
    // Chemins visés par M/E (le moteur lit `me` sur toutes les routes sauf DSK, sorties, délais, LIÉ) :
    // `me` n'est ajouté que hors du M/E 1 — à 1 M/E les requêtes restent celles d'avant, à l'octet.
    function meScoped(path){ return !/^(dsk\/|outputs|delays|me\/|latency|log_level|overlay|library\/)/.test(String(path||'')); }
    function meBody(path,body){ return (nMes>1&&meCur!==1&&meScoped(path))?Object.assign({},body||{},{me:meCur}):body; }
    function meScope(){ return 'mx-me:'+(SCOPE||('vmid'+VMID)); }
    // Disposition : empilée jusqu'à 2 M/E, onglets au-delà (décision de Cyril du 28/11).
    function meStacked(){ return nMes===2; }
    function meAirOf(k){ const r=meRaw&&meRaw.me&&meRaw.me[String(k)]; return !!(r&&r.on_air); }
    function meTabsHtml(){
        const i=meCur-1, tabs=[];
        for(let k=1;k<=nMes;k++){
            const air=meAirOf(k), d=meDoc(k)||{};
            const tip=T('plugin.mixer.me_tab_tip','M/E {k} · PGM {pgm} · PVW {pvw}').replace('{k}',k).replace('{pgm}',srcName(d.pgm)).replace('{pvw}',srcName(d.pvw));
            tabs.push(`<button type="button" class="ctl-segtab${k===meCur?' on':''}${air?' on2':''}" role="tab" data-me-tab="${k}" aria-selected="${k===meCur}"
                title="${esc(tip)}" onclick="__mx.meFocus(${k})">M/E ${k} <span class="ctl-flag ctl-flag--2">${esc(T('plugin.mixer.me_on_air','ON'))}</span></button>`);
        }
        return `<div class="ctl-segtabs mx-me-tabs" role="tablist" style="--n:${nMes};--i:${i}" aria-label="${esc(T('plugin.mixer.me_tabs','Bancs M/E'))}"><span class="ctl-segtabs-ind" aria-hidden="true"></span>${tabs.join('')}</div>`;
    }
    // Étiquette d'état d'antenne d'un M/E : « ON AIR » (visible sur une sortie tally), avec le M/E
    // qui la porte quand elle passe par une ré-entrée (« via M/E 1 »).
    function meAirHtml(k){
        const d=meDoc(k)||{}, via=(d.on_air_via||[]).filter(x=>x!==k);
        const lab=via.length?T('plugin.mixer.me_on_air_via','ON AIR via M/E {k}').replace('{k}',via.join(', ')):T('plugin.mixer.me_on_air_full','ON AIR');
        return `<span class="mx-air-state mx-me-air${meAirOf(k)?' on2':''}" data-me-air="${k}"><span class="ctl-flag ctl-flag--2">${esc(lab)}</span></span>`;
    }
    function meHeadHtml(k,focus){
        const d=meDoc(k)||{};
        const st=T('plugin.mixer.me_state','PGM {pgm} · PVW {pvw}').replace('{pgm}',srcName(d.pgm)).replace('{pvw}',srcName(d.pvw))
            +(d.transition?T('plugin.mixer.transition_running',' · transition en cours'):'');
        return `<div class="mx-me-head"><span class="ctl-bus-lab ctl-bus-lab--tag mx-me-tag">M/E ${k}</span>${meAirHtml(k)}<span class="meta mx-me-st" data-me-st="${k}">${esc(st)}</span>
            ${focus?'':`<button type="button" class="ctl-push ctl-push--small" onclick="__mx.meFocus(${k})">${esc(T('plugin.mixer.me_edit','Régler ce M/E'))}</button>`}</div>`;
    }
    // Rangées PGM/PVW d'un banc compact : mêmes touches, même pagination (busCap), SA page à lui.
    function meBankRows(k){
        const d=meDoc(k)||{}, s=meRaw||{}, inputs=s.inputs||[], unw=T('plugin.mixer.unwired','non câblé'), BL={pgm:'BGD A',pvw:'BGD B'};
        const items=srcItems(s,k), loops=meLoopSet(k), n=items.length;
        return ['pgm','pvw'].map(bus=>{
            const sel=d[bus];
            const row={id:`mx-me${k}-bus-${bus}`, bus, sel, selIdx:srcIdx(items,sel), labelId:`mx-me${k}-${bus}-label`, shift:`__mx.meShift(${k})`,
                key:i=>{ const it=items[i], act=`__mx.meBus(${k},'${bus}',${jsv(it.v)})`;
                    if(it.me) return meKeyHtml(bus,it,sel===it.v,loops.has(it.me),act,` data-me="${k}"`);
                    return busKeyHtml(bus,i,sel===i,!!inputs[i],inputs[i]||unw,
                        T('plugin.mixer.bus_input_aria','{bus} entrée #{i}').replace('{bus}','M/E '+k+' '+BL[bus]).replace('{i}', i),act,` data-me="${k}"`); }};
            return `<div class="mx-bus-row"><span class="ctl-bus-lab ctl-bus-lab--tag" data-bus="${bus}" id="${row.labelId}">${esc(BL[bus])}</span>${lkEngine?linkSlotHtml(`me${k}.${bus}`):''}
                <div class="mx-bus-btns" id="${row.id}">${srcKeysHtml(row,n,mePages[k]||0)}</div></div>`;
        }).join('');
    }
    // Transition suivante, keyers à l'antenne, LIÉ, AUTO et CUT d'un banc compact.
    function meBankTake(k){
        const d=meDoc(k)||{}, ks=d.keyers||[], nt=d.next_targets||{}, nk=Array.isArray(nt.keyers)?nt.keyers:[];
        const tg=[{key:'bgd', label:'BKGD', on:nt.bgd!==false}].concat(ks.map((_,i)=>({key:'k'+i, label:'KEY '+(i+1), on:!!nk[i]})));
        const next=tg.map(t=>`<button type="button" class="ctl-bus ctl-bus--panel" data-bus="dsk" data-me-target="${t.key}" aria-pressed="${t.on?'true':'false'}"
                aria-label="${esc(T('plugin.mixer.next_aria','Transition suivante : {l}').replace('{l}','M/E '+k+' '+t.label))}" onclick="__mx.meTarget(${k},'${t.key}')"><span class="ctl-bus-cap">${esc(t.label)}</span></button>`).join('');
        const air=ks.map((x,i)=>`<button type="button" class="ctl-bus ctl-bus--panel" data-bus="dsk" data-me-kair="${i}" aria-pressed="${x&&x.active?'true':'false'}"
                aria-label="${esc('M/E '+k+' '+kName(i)+' ON AIR')}" onclick="__mx.meKeyerAir(${k},${i})"><span class="ctl-bus-cap">${esc(kName(i))}<small>ON AIR</small></span></button>`).join('');
        return `<div class="mx-me-take" role="group" aria-label="${esc(T('plugin.mixer.transition_aria','Transition'))}">
            <div class="mx-next" role="group" aria-label="${esc(T('plugin.mixer.next_transition_state','Transition suivante · état'))}">${next}</div>
            <div class="mx-keys-grid" role="group" aria-label="${esc(T('plugin.mixer.keyers_indep','Keyers indépendants'))}">${air}</div>
            <div class="mx-take-row mx-exec">${meLinkedHtml(k)}
                <button type="button" class="ctl-bus ctl-bus--panel ctl-bus--action ctl-bus--big btn-dissolve" data-bus="dis" onclick="__mx.meTake(${k})" aria-label="${esc('M/E '+k+' AUTO')}"><span class="ctl-bus-cap">AUTO</span></button>
                <button type="button" class="ctl-bus ctl-bus--panel ctl-bus--action ctl-bus--big btn-cut" data-bus="pgm" onclick="__mx.meTake(${k},0)" aria-label="${esc('M/E '+k+' CUT')}"><span class="ctl-bus-cap">CUT</span></button>
            </div></div>`;
    }
    // LIÉ : touche bascule (comme TIE d'un DSK) — CUT ou AUTO d'un M/E lié part avec tous les liés.
    function meLinkedHtml(k){
        const d=meDoc(k)||{};
        return `<button type="button" class="ctl-bus ctl-bus--panel ctl-bus--big" data-bus="pvw" data-me-linked="${k}" aria-pressed="${d.linked?'true':'false'}" onclick="__mx.meLinked(${k})"
            aria-label="${esc(T('plugin.mixer.me_linked_aria','M/E {k} lié : CUT et AUTO partent avec les autres M/E liés').replace('{k}',k))}"
            title="${esc(T('plugin.mixer.me_linked_tip','Lié : CUT et AUTO partent sur la même image que les autres M/E liés, chacun avec sa durée'))}"><span class="ctl-bus-cap">${esc(T('plugin.mixer.me_linked','LIÉ'))}</span></button>`;
    }
    function meBankHtml(k){
        return `<section class="mx-mebank" data-me-bank="${k}" aria-label="M/E ${k}">${meHeadHtml(k,false)}
            <div class="mx-me">${meBankRows(k)}</div>${meBankTake(k)}</section>`;
    }
    // Bancs compacts redessinés seulement s'ils ont changé (un rendu sous le doigt perdrait l'appui).
    function meBanksRender(){
        if(!EL||nMes<2) return;
        if(meStacked()) for(let k=1;k<=nMes;k++){ if(k===meCur) continue; const el=$(`#mx-mebank-${k}`); if(!el) continue;
            const h=meBankHtml(k); if(el._mxBank!==h){ el.innerHTML=h; el._mxBank=h; } }
        const tb=$('#mx-me-tabs-slot'); if(tb){ const h=meTabsHtml(); if(tb._mxTabs!==h){ tb.innerHTML=h; tb._mxTabs=h; } }
        const hd=$('#mx-me-curhead'); if(hd){ const h=meHeadHtml(meCur,true); if(hd._mxHead!==h){ hd.innerHTML=h; hd._mxHead=h; } }
        $all(`#mx-view-ops [data-me-linked="${meCur}"], #mx-set-page [data-me-linked="${meCur}"]`).forEach(lk=>{ const d=meDoc(meCur)||{}; lk.setAttribute('aria-pressed',d.linked?'true':'false'); });
    }
    async function mePost(path,body){
        if(VMID==null) return false;
        try{
            const r=await fetch(`/api/containers/${VMID}/plugin/${path}`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body||{})});
            if(!r.ok){ let j={}; try { j=await r.json(); } catch (_) {} throw new Error(engineErr(j,r.status)); }
            clearError(); return true;
        }catch(e){ showError(e.message); return false; }
        finally{ fetchState({fullRebuild:false}); }
    }
    function meBus(k,bus,v){ return mePost(bus,{input:v, me:k}); }
    function meShift(k){
        const L=busLayout(busTotal(meRaw||state,k),busCap,mePages[k]||0); if(!L.shift) return;
        mePages[k]=(L.page+1)%L.pages; meBanksRender();
    }
    function meTarget(k,key){
        const d=meDoc(k)||{}, nt=d.next_targets||{}, ks=(Array.isArray(nt.keyers)?nt.keyers:[]).map(Boolean);
        while(ks.length<(d.keyers||[]).length) ks.push(false);
        let bgd=nt.bgd!==false;
        if(key==='bgd') bgd=!bgd; else { const i=parseInt(key.slice(1),10); ks[i]=!ks[i]; }
        if(!bgd&&!ks.some(Boolean)) bgd=true;
        return mePost('targets',{bgd, keyer:!!ks[0], keyers:ks, me:k});
    }
    function meKeyerAir(k,i){ const d=meDoc(k)||{}, x=(d.keyers||[])[i]; if(!x) return; return mePost('keyer/active',{keyer:i+1, active:!x.active, me:k}); }
    // AUTO d'un banc compact : SA durée (celle du M/E) ; CUT : 0.
    function meTake(k,dur){ return mePost('take',dur===0?{duration_ms:0, me:k}:{me:k}); }
    function meLinked(k){ const d=meDoc(k)||{}; return mePost('me/linked',{me:k, linked:!d.linked}); }
    // Choisir le M/E du pupitre complet : préférence du POSTE, page de SHIFT gardée par M/E.
    function meFocus(k){
        k=Math.max(1,Math.min(nMes,k|0||1)); if(k===meCur&&state) return;
        mePages[meCur]=busPage; meCur=k; busPage=mePages[k]||0;
        try { localStorage.setItem(meScope(), String(k)); } catch (_) {}
        rowPrefs=rowPrefsLoad(); sideKeyer=0;
        if(meRaw){ state=meView(meRaw,meCur); renderEditor(state); }
    }
    function renderEditor(s){
        keyers=keyersFromState(s); keyer=keyers[0]||defaultKeyer();
        dskEngine=Array.isArray(s.dsks); dsks=dskEngine?s.dsks.map(layerOf):[]; layers=keyers.concat(dsks);
        legacyEngine=!Array.isArray(s.keyers);
        outputsFromState(s);
        linksFromState(s);
        frameRate=parseInt(s.frame_rate,10)||0;
        if(s.preset) preset=presetFromState(s.preset);   // AVANT le HTML : le sens (N/R) s'y dessine
        autoTypeOk=!!(s.caps&&Array.isArray(s.caps.keyer_auto_modes));
        engineKeyerTypes=(s.caps&&Array.isArray(s.caps.keyer_types))?s.caps.keyer_types:null;
        keyColorAssumed=!!(s.caps&&s.caps.key_colorimetry_assumed);
        if(sideKeyer>=keyers.length) sideKeyer=0;
        if(sideDsk>=dsks.length) sideDsk=0;
        lastTypes=layers.map(k=>k.type+'|'+(k.url||'')).join(',');
        kfSigLast=kfSig();
        lastPresets=JSON.stringify(s.keyer_presets||null);
        if(s.next_targets) targets=targetsFromState(s.next_targets);
        const n=busN(s), pgm=s.pgm, pvw=s.pvw, nT=busTotal(s);
        const srcRows=srcRowsOf(s);
        // Plusieurs M/E (0.23.76) : bancs compacts au-dessus (M/E de numéro supérieur) et au-dessous,
        // dans l'ordre du signal ; au-delà de 2 M/E, les onglets seuls.
        const multi=nMes>1, bank=k=>`<div class="mx-mebank-slot" id="mx-mebank-${k}"></div>`;
        let above='', below='';
        if(multi&&meStacked()) for(let k=nMes;k>=1;k--){ if(k===meCur) continue; if(k>meCur) above+=bank(k); else below+=bank(k); }
        const transStatus=s.transition?T('plugin.mixer.transition_running',' · transition en cours'):'';
        // Un pupitre ATEM n'a qu'un nombre FIXE de boutons de bus selon son modèle (8 sur la
        // plupart). Au-delà, ces entrées ne sont atteignables que depuis cette page : on le DIT.
        const tr=(k,fb)=>{const v=window.t?window.t(k):''; return (v&&v!==k)?v:fb;};
        const overflowNote=n>8
            ? `<div class="mx-inputs-note meta">${esc(tr('js.mixer.inputs_note',
                "{n} entrées. Un pupitre ATEM n'adresse que les entrées couvertes par ses boutons de bus (8 sur la plupart des modèles) ; les suivantes se pilotent ici.").replace('{n}', n))}</div>`
            : '';
        const cfgWarn=s.config_warning
            ? `<div class="mx-error" role="alert"><span>⚠ ${esc(s.config_warning)}</span></div>` : '';
        EL.innerHTML=`<div class="tabs" role="tablist">
                <button type="button" class="tab${view==='ops'?' active':''}" role="tab" data-view="ops" aria-selected="${view==='ops'}">${esc(T('plugin.mixer.tab_ops','Exploitation'))}</button>
                <button type="button" class="tab${view==='delays'?' active':''}" role="tab" data-view="delays" aria-selected="${view==='delays'}">${esc(T('plugin.mixer.tab_delays','Entrées & délais'))}</button>
                <button type="button" class="tab${view==='settings'?' active':''}" role="tab" data-view="settings" aria-selected="${view==='settings'}">${esc(T('plugin.mixer.tab_settings','Réglages'))}</button>
            </div>
            <div id="mx-error-slot"></div>
            <div id="mx-view-delays"${view==='delays'?'':' hidden'}></div>
            <div id="mx-view-settings"${view==='settings'?'':' hidden'}>${view==='settings'?settingsHtml(s):''}</div>
            <div id="mx-view-ops" class="mx-ops${sideOpen?' side-open':''}"${view==='ops'?'':' hidden'}>
            <div class="mx-desk">${cfgWarn}
            <div class="mx-desk-head">
                <div id="mx-state-bar" class="mx-state-bar">BGD A = ${srcName(pgm)} · BGD B = ${srcName(pvw)}${transStatus}</div>
                <button type="button" class="ctl-push ctl-push--small mx-side-toggle" id="mx-side-toggle" aria-controls="mx-side" aria-expanded="${sideOpen?'true':'false'}"
                    onclick="__mx.sideToggle()">${esc(T('plugin.mixer.side_open','Réglages'))}</button>
            </div>
            <div id="mx-atem-chip" class="meta" style="margin:4px 0"></div>
            ${overflowNote}${auxZoneHtml(s)}${multi&&!meStacked()?`<div id="mx-me-tabs-slot" class="mx-me-tabs-slot">${meTabsHtml()}</div>`:''}${above}${
                multi?`<div id="mx-me-curhead" class="mx-me-curhead">${meHeadHtml(meCur,true)}</div>`:''}
            <div class="mx-transition-zone">${keyerRowsHtml(srcRows.slice(2),nT)}${tbarHtml()}
                <div class="mx-me">
                ${busRowHtml(srcRows[0],nT)}
                ${busRowHtml(srcRows[1],nT)}
                ${takeBlockHtml(s)}
                </div>
            </div>${below}${multi&&meCur!==1&&dskEngine&&dsks.length?`<div class="mx-take mx-dsk-global">${dskRowHtml()}</div>`:''}
            </div>
            <div class="mx-side-scrim" onclick="__mx.sideClose()" aria-hidden="true"></div>
            <aside class="mx-side" id="mx-side" aria-label="${esc(T('plugin.mixer.side_title','Réglages'))}"${sideOpen?'':' hidden'}>
                ${view==='settings'?'':sideHtml(s)}
            </aside>
            </div>`;
        $all('.tabs [data-view]').forEach(b=>b.addEventListener('click',()=>setView(b.dataset.view)));
        renderDelays(s);
        renderError(); bindKeyers(EL); patternKnobsMount(EL); keyerKnobsMount(EL); dveMount(); sideBindGestures();
        busObserve(); busMeasure();      // combien de touches tiennent (et SHIFT s'il en manque)
        tallyCtl = null;                 // l'innerHTML vient de jeter le contrôle précédent
        tallyMonter();
        dskEnabled=!!s.overlay_enabled;
        wipeKnobsMount();
        presetApplyToUi();
        compInk=null; compRender(); compLibSync(s);
        tbarMount(); lastTransition=s.transition||null; lastPgm=s.pgm; lastPvw=s.pvw;
        if(tbarCtl){
            if(s.transition){const elapsed=Math.max(0,Date.now()-(s.transition.start||0)*1000), remaining=Math.max(0,s.transition.duration_ms-elapsed); tbarCtl.set(Math.min(1,elapsed/s.transition.duration_ms)); if(remaining>0) tbarCtl.animateTo(1,remaining);}
            else if(s.manual_mix) tbarCtl.set(Math.max(0,Math.min(1,s.manual_mix.alpha)));
            else tbarCtl.set(0);
        }
        dskPreviewStart();
        refreshAtemChip();
        meBanksRender();
        setNavLast=view==='settings'?setNavKeysHtml():'';
        autoSigLast=autoSig();
    }

    // ─── Réglages du volet (0.23.44) : rotatifs du CATALOGUE (BobiControls), montés après le rendu ─
    // Géométrie (angle, centre, répétition, symétrie) : figée au départ d'un volet, vaut pour le
    // suivant. Bordure (largeur, douceurs, couleur) et douceur : vivantes, agissent sur le volet en cours.
    const WIPE_KNOBS=[
        {f:'angle',  g:'geo', label:['plugin.mixer.wipe_angle','Angle'], min:0, max:360, step:1, def:0, fmt:'deg',
         tip:['plugin.mixer.wipe_angle_tip','Linéaire : direction du volet. Formes : rotation.']},
        {f:'center_x', g:'geo', label:['plugin.mixer.wipe_center_x','Centre X'], min:0, max:1, step:0.01, def:0.5, fmt:'pct'},
        {f:'center_y', g:'geo', label:['plugin.mixer.wipe_center_y','Centre Y'], min:0, max:1, step:0.01, def:0.5, fmt:'pct'},
        {f:'repeat', g:'geo', label:['plugin.mixer.wipe_repeat','Répétition'], min:1, max:16, step:1, def:1, fmt:'int',
         tip:['plugin.mixer.wipe_repeat_tip','Linéaire : nombre de bandes (stores). Formes : grille N × N.']},
        {f:'border_width', g:'border', label:['plugin.mixer.wipe_border_width','Largeur'], min:0, max:0.5, step:0.005, def:0, fmt:'pct'},
        {f:'border_soft_in', g:'border', label:['plugin.mixer.wipe_border_soft_in','Douceur interne'], min:0, max:1, step:0.01, def:0, fmt:'pct',
         tip:['plugin.mixer.wipe_border_soft_in_tip','Bord de la bordure du côté de la source qui part']},
        {f:'border_soft_out', g:'border', label:['plugin.mixer.wipe_border_soft_out','Douceur externe'], min:0, max:1, step:0.01, def:0, fmt:'pct',
         tip:['plugin.mixer.wipe_border_soft_out_tip','Bord de la bordure du côté de la source qui arrive']}];
    function wipeFmt(fmt){
        return fmt==='deg'?(v=>Math.round(v)+'°'):fmt==='int'?(v=>String(Math.round(v))):(v=>Math.round(v*1000)/10+'%');
    }
    function wipeSettingsHtml(){
        const kn=g=>WIPE_KNOBS.filter(k=>k.g===g).map(k=>`<div class="mx-wknob" data-wf="${k.f}"${k.tip?` title="${esc(T(...k.tip))}"`:''}></div>`).join('');
        const w=preset.wipe;
        return `<div id="mx-wipe-settings" class="mx-wipe-controls mx-wipe-settings" hidden>
            <div class="mx-k-row mx-k-knobs"><span class="mx-preset-section-label">${esc(T('plugin.mixer.wipe_geometry','Géométrie'))}</span>${kn('geo')}
                <button type="button" role="switch" class="ctl-push ctl-push--led ctl-push--small" id="mx-wipe-sym" aria-pressed="${w.symmetry?'true':'false'}"
                    title="${esc(T('plugin.mixer.wipe_symmetry_tip','Linéaire : départ du centre vers les deux bords (porte coulissante). Horloge : deux aiguilles.'))}"
                    onclick="__mx.wipeSymToggle()"><span class="ctl-led"></span>${esc(T('plugin.mixer.wipe_symmetry','Symétrie'))}</button></div>
            <div class="mx-k-row mx-k-knobs"><span class="mx-preset-section-label">${esc(T('plugin.mixer.wipe_border','Bordure'))}</span>${kn('border')}
                <label class="mx-k-field"><span class="ctl-knob-name">${esc(T('plugin.mixer.wipe_border_color','Couleur'))}</span>
                    <input type="color" class="ctl-color" id="mx-wipe-bcolor" value="${esc(String(w.border_color||'#ffffff').toLowerCase())}"
                        aria-label="${esc(T('plugin.mixer.wipe_border_color_aria','Couleur de la bordure du volet'))}" onchange="__mx.wipeColorSet(this.value)"></label></div>
        </div>`;
    }
    function wipeKnobsMount(){
        Object.values(wipeKnobs).forEach(c=>{ try{ c.destroy(); }catch(_){} });
        wipeKnobs={};
        if(!window.BobiControls) return;
        $all('.mx-wknob[data-wf]').forEach(el=>{
            const k=COMP_KNOBS.find(x=>x.f===el.dataset.wf); if(!k) return;   // douceur comprise (0.23.65)
            const v=preset.wipe[k.f]!=null?preset.wipe[k.f]:k.def;
            const c=window.BobiControls.create('knob', el, {label:T(...k.label), min:k.min, max:k.max, step:k.step,
                default:k.def, value:v, format:wipeFmt(k.fmt), integer:k.fmt==='int'});
            c.on('input', x=>wipeFieldSet(k.f, x, false));
            c.on('change', x=>wipeFieldSet(k.f, x, true));
            wipeKnobs[k.f]=c;
        });
    }
    // Un geste de rotatif : la valeur part au moteur au plus toutes les 100 ms, et à la fin du geste.
    function wipeFieldSet(f,v,final){
        preset.wipe[f]=v; wipeEditUntil=Date.now()+1500;
        if(final){ if(wipePostTimer){ clearTimeout(wipePostTimer); wipePostTimer=null; } presetChange(); return; }
        if(!wipePostTimer) wipePostTimer=setTimeout(()=>{ wipePostTimer=null; presetChange(); },100);
    }
    function wipeSymToggle(){ preset.wipe.symmetry=!preset.wipe.symmetry; presetApplyToUi(); presetChange(); }
    function wipeColorSet(v){ preset.wipe.border_color=String(v||'#ffffff').toLowerCase(); presetChange(); }

    // ─── VOLETS COMPOSÉS : bibliothèque et éditeur (0.23.47) ─────────────────────────────────
    // Choix de l'utilisateur (29/10) : maquette A (volet 1 | résultat | volet 2), la CHRONOLOGIE de
    // la B (courses des deux volets, décalage et profondeur réglables sur la ligne de temps) et la
    // BIBLIOTHÈQUE en vignettes animées de la C. Contrôles du catalogue : BobiControls (rotatifs,
    // courbes à poignées, fader), ctl-shape, ctl-push (--tile, --led, --danger), ctl-color,
    // ctl-preview. L'éditeur travaille sur un BROUILLON : rien ne part au moteur avant
    // « Enregistrer » ; « Prochaine transition » rappelle le volet composé enregistré.
    // Les aperçus sont calculés ici avec les formules du moteur (champ de distance, rampe, bordure
    // en deux couches, union = max, intersection = min, décalage = clamp(m1 − c2(a2)),
    // a2 = profondeur · (1 − |2u − 1|)) — une image réduite, pas les octets du moteur.
    const COMP_OPS=[['union','plugin.mixer.comp_op_union','Union'],['intersection','plugin.mixer.comp_op_intersection','Intersection'],
                    ['offset','plugin.mixer.comp_op_offset','Décalage']];
    const COMP_KNOBS=[{f:'softness', g:'geo', label:['plugin.mixer.softness','Douceur'], min:0, max:1, step:0.01, def:0.10, fmt:'pct'}].concat(WIPE_KNOBS);
    let compLib={}, compNamesSeen=null, compDraft=null, compOpen=false, compSel=null, compAnim=true, compT=0;
    let compCtl=[], compCurves=null, compFader=null, compTicking=false, compRaf=0, compT0=0;
    // Bibliothèque COMMUNE (0.23.54, décision de Cyril du 29/10) : celle de l'INSTALLATION, partagée
    // par tous les mélangeurs (app/plugin_library.py, genre wipe_composite). Lecture au login ;
    // enregistrer, supprimer et rappeler sous le droit opérateur (plugins.operate) — l'orchestrateur
    // décide, l'interface traduit son refus. Un rappel COPIE le volet ici (jamais un lien) : supprimé
    // de la bibliothèque, il reste dans les mélangeurs qui l'ont rappelé.
    const LIB_KIND='wipe_composite';
    let libSaves=[], libLoaded=false, libSel=null;
    const compFields=new Map();
    function compDefault(){
        return {op:'union', offset:0.30, depth:0.50,
                a:Object.assign({}, WIPE_DEF, {direction:'iris'}), b:Object.assign({}, WIPE_DEF, {direction:'linear', angle:30})};
    }
    function compClone(c){ return JSON.parse(JSON.stringify(c)); }
    // ── moteur d'aperçu (mêmes formules que le moteur, image réduite) ──
    const STAR_K=0.381966;
    // Cœur : même table que le moteur (_heart_table : 1024 directions, 4000 pas de 0,0005 à 2,
    // interpolation linéaire entre directions) — calculée une fois, à la première vignette.
    let heartTab=null;
    function heartR(p){
        const N=1024;
        if(!heartTab){
            heartTab=new Float64Array(N); const T=4000, t0=0.0005, dt=(2.0-t0)/(T-1);
            for(let i=0;i<N;i++){ const a=i/N*2*Math.PI, c=Math.cos(a), sn=Math.sin(a); let j=0, t=t0;
                for(;j<T;j++){ t=t0+j*dt; const X=t*c, Y=t*sn, q=X*X+Y*Y-1; if(q*q*q-X*X*Y*Y*Y>=0) break; }
                heartTab[i]=j<T?t:t0; }
            heartTab.min=Math.min(...heartTab);
        }
        const x=p/(2*Math.PI)*N, i0=Math.floor(x)%N, f=x-Math.floor(x);
        return heartTab[i0]*(1-f)+heartTab[(i0+1)%N]*f;
    }
    function compGeom(w){
        const name=String(w.direction||'linear'), shape=(name in MX_LEGACY_ANGLES)?'linear':name;
        return {shape, ang:((MX_LEGACY_ANGLES[name]||0)+(+w.angle||0))%360, cx:+(w.center_x??0.5), cy:+(w.center_y??0.5),
                sym:!!w.symmetry, rep:Math.max(1,Math.min(16,Math.round(+w.repeat||1)))};
    }
    function compField(w,W,H){
        const g=compGeom(w), key=[W,H,g.shape,g.ang,g.cx,g.cy,g.sym,g.rep].join('|');
        if(compFields.has(key)) return compFields.get(key);
        const d=new Float32Array(W*H), a=g.ang*Math.PI/180, c=Math.cos(a), sn=Math.sin(a), cx=g.cx*W, cy=g.cy*H, rep=g.rep;
        let umin=Infinity; for(const x of [0,W-1]) for(const y of [0,H-1]) umin=Math.min(umin,(x+.5-cx)*c+(y+.5-cy)*sn);
        const lh=W/2*Math.abs(c)+H/2*Math.abs(sn), P=2*lh/rep, cw=W/rep, chh=H/rep;
        let hx=W/2, hy=H/2; if(g.shape!=='linear'&&rep>1){ hx=cw/2; hy=chh/2; }
        const rd=Math.hypot(hx,hy);
        for(let y=0;y<H;y++) for(let x=0;x<W;x++){
            let u=(x+.5-cx)*c+(y+.5-cy)*sn, v=(y+.5-cy)*c-(x+.5-cx)*sn, dd;
            if(g.shape==='linear'){
                if(g.sym){ if(rep>1){ const ph=rep%2?0:P/2; u=((u-ph+P/2)%P+P)%P-P/2; } dd=Math.abs(u); }
                else { dd=u-umin; if(rep>1) dd=dd%P; }
                dd/=lh;
            } else {
                if(rep>1){ const pu=rep%2?0:cw/2, pv=rep%2?0:chh/2; u=((u-pu+cw/2)%cw+cw)%cw-cw/2; v=((v-pv+chh/2)%chh+chh)%chh-chh/2; }
                const r=Math.hypot(u,v);
                if(g.shape==='box') dd=Math.max(Math.abs(u)/hx,Math.abs(v)/hy);
                else if(g.shape==='diamond') dd=(Math.abs(u)/hx+Math.abs(v)/hy)/2;
                else if(g.shape==='iris') dd=r/rd;
                else if(g.shape==='clock'){ const p=Math.atan2(u,-v); dd=g.sym?Math.abs(p)/Math.PI:((p+2*Math.PI)%(2*Math.PI))/(2*Math.PI); }
                else if(g.shape==='star'){ const z=2*Math.PI/5; let p=((Math.atan2(u,-v)%z)+z)%z; p=Math.min(p,z-p);
                    const c0=Math.cos(Math.PI/5), s0=Math.sin(Math.PI/5), rho=STAR_K*s0/(STAR_K*s0*Math.cos(p)+(1-STAR_K*c0)*Math.sin(p)); dd=r*STAR_K/(rd*rho); }
                else { const p=((Math.atan2(-v,u)%(2*Math.PI))+2*Math.PI)%(2*Math.PI), R=heartR(p); dd=r*heartTab.min/(rd*R); }
            }
            d[y*W+x]=dd;
        }
        let mn=Infinity, mx=-Infinity; for(const v of d){ if(v<mn) mn=v; if(v>mx) mx=v; }
        for(let i=0;i<d.length;i++) d[i]-=mn;
        // Un pixel en unités de d (douceur minimale) : mêmes règles que le moteur (_shape_px).
        const out={d, M:Math.max(mx-mn,1e-6), px:g.shape==='linear'?1/lh:(g.shape==='clock'?0.002:((g.shape==='box'||g.shape==='diamond')?1/Math.min(hx,hy):1/rd))};
        if(compFields.size>40) compFields.clear();
        compFields.set(key,out); return out;
    }
    function compMasks(alpha,w,W,H){
        const {d,M,px}=compField(w,W,H), n=d.length, c=new Float32Array(n), b=new Float32Array(n), a=Math.min(1,Math.max(0,alpha)), rev=!!w.reverse;
        const ramp=(dd,e,s)=>Math.min(1,Math.max(0,(rev?(dd-(M-e-s/2)):(e+s/2-dd))/s));
        const bw=(+w.border_width||0)*M;
        if(bw<=0){ const s=Math.max(px,(w.softness??0.1)*M), mg=.01*s, e=(-s/2-mg)+a*(M+s+2*mg);
            for(let i=0;i<n;i++) c[i]=b[i]=ramp(d[i],e,s); return {c,b,color:null}; }
        const sA=Math.max(px,(+w.border_soft_in||0)*M), sB=Math.max(px,(+w.border_soft_out||0)*M), mg=.01*Math.max(sA,sB);
        const e0=Math.min(-sB/2,-sA/2-bw)-mg, e1=Math.max(M+sB/2,M+sA/2-bw)+mg, e=e0+a*(e1-e0);
        for(let i=0;i<n;i++){ c[i]=ramp(d[i],e+bw,sA); b[i]=ramp(d[i],e,sB); }
        return {c,b,color:w.border_color||'#ffffff'};
    }
    function compA2(C,a){
        if(C.op!=='offset') return a;
        const u=a<=C.offset?0:Math.min(1,(a-C.offset)/(1-C.offset));
        return C.depth*(1-Math.abs(2*u-1));
    }
    function compMix(alpha,C,W,H){
        const a=Math.min(1,Math.max(0,alpha)), a2=compA2(C,a), A=compMasks(a,C.a,W,H), B=compMasks(a2,C.b,W,H);
        const n=A.b.length, c=new Float32Array(n), b=new Float32Array(n);
        for(let i=0;i<n;i++){
            if(C.op==='union'){ b[i]=Math.max(A.b[i],B.b[i]); c[i]=Math.max(A.c[i],B.c[i]); }
            else if(C.op==='intersection'){ b[i]=Math.min(A.b[i],B.b[i]); c[i]=Math.min(A.c[i],B.c[i]); }
            else { b[i]=Math.max(0,A.b[i]-B.c[i]); c[i]=Math.max(0,A.c[i]-B.b[i]); }
        }
        return {c,b,color:(+C.a.border_width>0?C.a.border_color:(+C.b.border_width>0?C.b.border_color:null))||'#ffffff', a2};
    }
    // Teintes du thème : A = fond (rayé), B = texte atténué (uni) — lisibles sans la couleur ; la
    // bordure garde SA couleur (c'est un réglage).
    let compInk=null;
    function compColors(cv){
        if(compInk) return compInk;
        const ctx=cv.getContext('2d'), cs=(window.getComputedStyle&&EL)?window.getComputedStyle(EL):null;
        const rgb=(css,fb)=>{ try{ ctx.fillStyle=fb; ctx.fillStyle=(css||'').trim()||fb; const f=ctx.fillStyle;
            if(f[0]==='#') return [parseInt(f.slice(1,3),16),parseInt(f.slice(3,5),16),parseInt(f.slice(5,7),16)];
            const m=f.match(/\d+(\.\d+)?/g); return m?m.slice(0,3).map(Number):[0,0,0]; }catch(_){ return [0,0,0]; } };
        compInk={a:rgb(cs&&cs.getPropertyValue('--bg-input'),'#181a1f'), a2:rgb(cs&&cs.getPropertyValue('--border'),'#2a2d34'),
                 b:rgb(cs&&cs.getPropertyValue('--text-muted'),'#8a8d94'), rgb};
        return compInk;
    }
    function compPaint(cv,m){
        if(!cv||!cv.getContext) return;
        const W=cv.width, H=cv.height, ctx=cv.getContext('2d'); if(!ctx) return;
        const ink=compColors(cv), col=ink.rgb(m.color||'#ffffff','#ffffff'), img=ctx.createImageData(W,H);
        for(let y=0;y<H;y++) for(let x=0;x<W;x++){
            const i=y*W+x, stripe=((x+y)>>2)&1, A=stripe?ink.a2:ink.a;
            for(let k=0;k<3;k++){ const t=A[k]*(1-m.c[i])+col[k]*m.c[i]; img.data[i*4+k]=t*(1-m.b[i])+ink.b[k]*m.b[i]; }
            img.data[i*4+3]=255;
        }
        ctx.putImageData(img,0,0);
    }
    // ── bibliothèque ──
    async function compLoad(){
        if(VMID==null) return;
        const lib=libFetch();
        try{
            const r=await fetch(`/api/containers/${VMID}/plugin/wipe/composites`); if(!r.ok) throw new Error('HTTP '+r.status);
            const j=await r.json(); compLib=(j&&j.composites)||{}; compNamesSeen=JSON.stringify((j&&j.names)||[]);
        }catch(_){ compLib={}; }
        await lib;
        compRender();
    }
    async function libFetch(){
        try{
            const r=await fetch(`/api/plugins/mixer/library?kind=${LIB_KIND}`); if(!r.ok) throw new Error('HTTP '+r.status);
            const j=await r.json(); libSaves=Array.isArray(j&&j.saves)?j.saves:[]; libLoaded=true;
        }catch(_){ libSaves=[]; libLoaded=false; }
        if(libSel!=null&&!libSaves.some(x=>x.id===libSel)) libSel=null;
    }
    async function libLoad(){ await libFetch(); compRender(); }
    function libDoc(sv){ const C=(sv&&sv.summary&&sv.summary.composite)||null;     // le résumé porte le volet entier
        return C&&C.a&&C.b?C:null; }
    function libErr(code,name){
        const known=['name_taken_local','local_full','bad_save','unknown_save','container_unreachable','unknown_composite','bad_name','forbidden'];
        const c=known.includes(code)?code:'other';
        return T('plugin.mixer.lib_err_'+c,{name_taken_local:'un volet de ce mélangeur porte déjà le nom « {name} » et il est différent : renommez-le d\'abord.',
            local_full:'ce mélangeur a déjà son nombre maximal de volets composés.',bad_save:'sauvegarde illisible.',
            unknown_save:'ce volet n\'est plus dans la bibliothèque.',container_unreachable:'mélangeur injoignable.',
            unknown_composite:'volet introuvable dans ce mélangeur (enregistrez-le d\'abord).',bad_name:'nom invalide.',
            forbidden:'droit opérateur requis.',other:'refusé ({code}).'}[c]).replace('{name}',name||'').replace('{code}',code||'');
    }
    async function libReq(method,url,body){
        const r=await fetch(url,Object.assign({method},body?{headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}:{}));
        let j={}; try{ j=await r.json(); }catch(_){}
        return {ok:r.ok, status:r.status, j:j||{}};
    }
    function libFail(res,name){
        const code=res.status===403?'forbidden':((res.j&&res.j.error)||('HTTP '+res.status));
        showError(T('plugin.mixer.lib_err','Bibliothèque commune : {msg}').replace('{msg}',libErr(code,(res.j&&res.j.params&&res.j.params.name)||name)));
    }
    // « Verser dans la bibliothèque » : le volet tel qu'ENREGISTRÉ dans ce mélangeur (capturé par
    // l'orchestrateur chez lui), jamais le brouillon de l'éditeur. Nom déjà pris → remplacer, sur
    // confirmation.
    async function compShare(){
        if(VMID==null||!compSel) return;
        const name=compSel, url=`/api/containers/${VMID}/library`;
        let res=await libReq('POST',url,{kind:LIB_KIND, name, item:name});
        if(res.status===409&&res.j.error==='name_taken'){
            const msg=T('plugin.mixer.lib_replace_msg','La bibliothèque commune a déjà un volet « {name} ». Le remplacer par celui de ce mélangeur ? Les mélangeurs qui l\'ont déjà rappelé gardent leur copie.').replace('{name}',name);
            const ok=window.mxlConfirm?await window.mxlConfirm({title:T('plugin.mixer.lib_share','Verser dans la bibliothèque'), message:msg,
                    confirmLabel:T('plugin.mixer.lib_replace','Remplacer'), cancelLabel:T('plugin.mixer.out_cancel','Annuler')})
                :window.confirm(msg);
            if(!ok) return;
            res=await libReq('POST',url,{kind:LIB_KIND, name, item:name, overwrite:true});
        }
        if(!res.ok){ libFail(res,name); return; }
        clearError();
        TOAST(T('plugin.mixer.lib_shared','« {name} » versé dans la bibliothèque commune').replace('{name}',name));
        libSel=res.j.id||null; await libLoad();
    }
    function libPick(id){ libSel=(libSel===id)?null:id; compRender(); }
    async function libAction(act){
        const sv=libSaves.find(x=>x.id===libSel); if(!sv||VMID==null) return;
        if(act==='delete'){
            const msg=T('plugin.mixer.lib_delete_msg','Retirer « {name} » de la bibliothèque commune ? Les mélangeurs qui l\'utilisent en gardent leur copie.').replace('{name}',sv.name);
            const ok=window.mxlConfirm?await window.mxlConfirm({title:T('plugin.mixer.lib_delete','Supprimer de la bibliothèque'), message:msg,
                    confirmLabel:T('plugin.mixer.comp_delete','Supprimer'), cancelLabel:T('plugin.mixer.out_cancel','Annuler'), danger:true})
                :window.confirm(msg);
            if(!ok) return;
            const res=await libReq('DELETE',`/api/plugins/mixer/library/${sv.id}`);
            if(!res.ok){ libFail(res,sv.name); return; }
            clearError(); libSel=null; await libLoad(); return;
        }
        if(act==='next'||act==='copy'){
            const res=await libReq('POST',`/api/containers/${VMID}/library/${sv.id}/recall`,{next:act==='next'});
            if(!res.ok){ libFail(res,sv.name); return; }
            clearError();
            if(act==='next'){ preset.mode='wipe'; preset.composite=sv.name; presetApplyToUi(); }
            TOAST(T(act==='next'?'plugin.mixer.lib_recalled_next':'plugin.mixer.lib_recalled_copy',
                    act==='next'?'« {name} » copié ici, prochaine transition':'« {name} » copié dans ce mélangeur').replace('{name}',sv.name));
            await compLoad();
        }
    }
    function compLibSync(s){       // /state porte la liste des noms : la recharger quand elle change
        const names=JSON.stringify((s&&s.wipe_composites)||[]);
        if(s&&Array.isArray(s.wipe_composites)&&names!==compNamesSeen){ compNamesSeen=names; compLoad(); }
        else compTilesLight();
    }
    // Marque d'un volet LOCAL : copie d'un volet de la bibliothèque commune (`lib` = id de la
    // sauvegarde), ou copie dont l'original a été retiré de la bibliothèque depuis.
    function compLibTag(C){
        if(!C||!C.lib) return '';
        const gone=libLoaded&&!libSaves.some(x=>x.id===C.lib);
        return `<span class="ctl-flag ctl-flag--tag" data-ctag="${gone?'gone':'lib'}" title="${esc(gone
            ?T('plugin.mixer.lib_tag_gone_tip','Copie d\'un volet retiré depuis de la bibliothèque commune : il reste ici.')
            :T('plugin.mixer.lib_tag_tip','Copie d\'un volet de la bibliothèque commune'))}">${esc(gone
            ?T('plugin.mixer.lib_tag_gone','Retiré'):T('plugin.mixer.lib_tag','Biblio.'))}</span>`;
    }
    function compTilesHtml(){
        const names=Object.keys(compLib).sort();
        const tiles=names.map(n=>`<button type="button" class="ctl-push ctl-push--tile${preset.composite===n?' on2':''}" data-cname="${esc(n)}"
                aria-pressed="${compOpen&&compSel===n?'true':'false'}" style="--ctl-tone2:var(--bus-pvw)"
                aria-label="${esc(T('plugin.mixer.comp_tile_aria','{name} : ouvrir dans l\'éditeur').replace('{name}',n))}">
                <canvas width="96" height="54" aria-hidden="true"></canvas>
                <span class="ctl-push__foot"><span>${esc(n)}</span>${compLibTag(compLib[n])}<span class="ctl-flag ctl-flag--2">${esc(T('plugin.mixer.comp_next_flag','Prochain'))}</span></span></button>`).join('');
        const sel=libSaves.find(x=>x.id===libSel);
        const common=libSaves.map(sv=>`<button type="button" class="ctl-push ctl-push--tile" data-clib="${sv.id}"
                aria-pressed="${libSel===sv.id?'true':'false'}"
                aria-label="${esc(T('plugin.mixer.lib_tile_aria','{name} (bibliothèque commune) : choisir').replace('{name}',sv.name))}"
                title="${esc(sv.author?T('plugin.mixer.lib_tile_by','Versé par {who}').replace('{who}',sv.author):'')}">
                <canvas width="96" height="54" aria-hidden="true"></canvas>
                <span class="ctl-push__foot"><span>${esc(sv.name)}</span></span></button>`).join('');
        return `<span class="mx-preset-section-label mx-comp-group">${esc(T('plugin.mixer.lib_local','Dans ce mélangeur'))}</span>
            <div class="mx-comp-lib" role="group" aria-label="${esc(T('plugin.mixer.lib_local','Dans ce mélangeur'))}">${tiles}
            <button type="button" class="ctl-push ctl-push--tile mx-comp-new" data-cnew aria-pressed="${compOpen&&!compSel?'true':'false'}">
                <span class="mx-comp-plus" aria-hidden="true">+</span><span>${esc(T('plugin.mixer.comp_new','Nouveau volet composé'))}</span></button></div>
            ${names.length?'':`<p class="meta">${esc(T('plugin.mixer.comp_none','Aucun volet composé dans ce mélangeur.'))}</p>`}
            <div class="mx-comp-common" data-ccommon>
                <span class="mx-preset-section-label mx-comp-group">${esc(T('plugin.mixer.lib_common','Bibliothèque commune'))}</span>
                <p class="meta">${esc(T('plugin.mixer.lib_common_hint','Partagée par tous les mélangeurs de l\'installation. Un rappel en fait une copie dans ce mélangeur.'))}</p>
                ${libLoaded?(libSaves.length?`<div class="mx-comp-lib" role="group" aria-label="${esc(T('plugin.mixer.lib_common','Bibliothèque commune'))}">${common}</div>`
                    :`<p class="meta">${esc(T('plugin.mixer.lib_empty','La bibliothèque commune est vide : « Verser dans la bibliothèque », dans l\'éditeur, y range un volet de ce mélangeur.'))}</p>`)
                    :`<p class="meta">${esc(T('plugin.mixer.lib_unavailable','Bibliothèque commune indisponible.'))}</p>`}
                ${sel?`<div class="mx-k-row mx-comp-actions" data-clibbar>
                    <button type="button" class="ctl-push ctl-push--small" data-lact="next"
                        title="${esc(T('plugin.mixer.lib_next_tip','Copie ce volet dans ce mélangeur et en fait la prochaine transition (Wipe)'))}">${esc(T('plugin.mixer.comp_recall','Prochaine transition'))}</button>
                    <button type="button" class="ctl-push ctl-push--small" data-lact="copy">${esc(T('plugin.mixer.lib_copy','Copier dans ce mélangeur'))}</button>
                    <button type="button" class="ctl-push ctl-push--small ctl-push--danger" data-lact="delete">${esc(T('plugin.mixer.lib_delete','Supprimer de la bibliothèque'))}</button>
                </div>`:''}
            </div>`;
    }
    function compTilesLight(){
        $all('[data-cname]').forEach(b=>{ b.classList.toggle('on2',preset.composite===b.dataset.cname);
            b.setAttribute('aria-pressed',compOpen&&compSel===b.dataset.cname?'true':'false'); });
    }
    function compSideHtml(side){
        const w=compDraft[side], lab=side==='a'?T('plugin.mixer.comp_side_a','Volet 1'):T('plugin.mixer.comp_side_b','Volet 2');
        return `<div class="mx-comp-side" data-cside="${side}">
            <span class="mx-preset-section-label">${esc(lab)}</span>
            <canvas class="ctl-preview" width="128" height="72" data-cpv="${side}" aria-hidden="true"></canvas>
            <div class="ctl-shape-row" role="radiogroup" aria-label="${esc(lab+' — '+T('plugin.mixer.wipe_type_aria','Forme du volet'))}">${
                MX_WIPE_TYPES.map(t=>`<button type="button" class="ctl-shape" role="radio" data-cshape="${t.key}" data-cside="${side}"
                    aria-checked="${shapeOn(t.key,w.direction,w.angle)?'true':'false'}" aria-label="${esc(t.label)}" title="${esc(t.label)}">${wipeIconSvg(t.key)}</button>`).join('')}</div>
            <div class="mx-k-row">
                <button type="button" role="switch" class="ctl-push ctl-push--led ctl-push--small" data-cflag="symmetry" data-cside="${side}" aria-pressed="${w.symmetry?'true':'false'}"
                    title="${esc(T('plugin.mixer.wipe_symmetry_tip','Linéaire : départ du centre vers les deux bords (porte coulissante). Horloge : deux aiguilles.'))}"><span class="ctl-led"></span>${esc(T('plugin.mixer.wipe_symmetry','Symétrie'))}</button>
                <button type="button" role="switch" class="ctl-push ctl-push--led ctl-push--small" data-cflag="reverse" data-cside="${side}" aria-pressed="${w.reverse?'true':'false'}"
                    title="${esc(T('plugin.mixer.comp_rev_tip','Ce volet dans le sens inverse (une forme se referme)'))}"><span class="ctl-led"></span>REV</button>
                <label class="mx-k-field"><span class="ctl-knob-name">${esc(T('plugin.mixer.wipe_border_color','Couleur'))}</span>
                    <input type="color" class="ctl-color" data-ccolor="${side}" value="${esc(String(w.border_color||'#ffffff').toLowerCase())}"
                        aria-label="${esc(lab+' — '+T('plugin.mixer.wipe_border_color_aria','Couleur de la bordure du volet'))}"></label></div>
            <div class="mx-k-row mx-k-knobs">${COMP_KNOBS.map(k=>`<div class="mx-cknob" data-cside="${side}" data-cf="${k.f}"${k.tip?` title="${esc(T(...k.tip))}"`:''}></div>`).join('')}</div>
        </div>`;
    }
    function compEditorHtml(){
        const C=compDraft;
        return `<div class="mx-comp-ed" id="mx-comp-ed">
            <div class="mx-comp-grid">
                ${compSideHtml('a')}
                <div class="mx-comp-mid">
                    <div class="mx-k-row" role="radiogroup" aria-label="${esc(T('plugin.mixer.comp_op','Combinaison'))}">${
                        COMP_OPS.map(([k,key,fb])=>`<button type="button" class="ctl-push ctl-push--led ctl-push--small" role="radio" data-cop="${k}"
                            aria-checked="${C.op===k?'true':'false'}"><span class="ctl-led"></span>${esc(T(key,fb))}</button>`).join('')}</div>
                    <span class="mx-preset-section-label">${esc(T('plugin.mixer.comp_result','Résultat'))}</span>
                    <canvas class="ctl-preview" width="192" height="108" data-cpv="r" aria-hidden="true"></canvas>
                    <span class="mx-preset-section-label">${esc(T('plugin.mixer.comp_timeline','Course des deux volets'))}</span>
                    <div id="mx-comp-curves"></div>
                    <div class="mx-k-row mx-k-knobs" id="mx-comp-opknobs"${C.op==='offset'?'':' hidden'}>
                        <div class="mx-cknob" data-cside="op" data-cf="offset"></div><div class="mx-cknob" data-cside="op" data-cf="depth"></div></div>
                    <div class="mx-k-row">
                        <button type="button" role="switch" class="ctl-push ctl-push--led ctl-push--small" id="mx-comp-anim" aria-pressed="${compAnim?'true':'false'}"><span class="ctl-led"></span>${esc(T('plugin.mixer.comp_anim','Animer'))}</button>
                        <div class="mx-comp-scrub" id="mx-comp-scrub"></div></div>
                </div>
                ${compSideHtml('b')}
            </div>
            <div class="mx-k-row mx-comp-actions">
                <input type="text" id="mx-comp-name" maxlength="32" value="${esc(compSel||'')}" placeholder="${esc(T('plugin.mixer.comp_name','Nom du volet composé'))}"
                    aria-label="${esc(T('plugin.mixer.comp_name','Nom du volet composé'))}">
                <button type="button" class="ctl-push ctl-push--small" data-cact="save">${esc(T('plugin.mixer.comp_save','Enregistrer'))}</button>
                <button type="button" class="ctl-push ctl-push--small ctl-push--led" data-cact="recall" aria-pressed="${compSel&&preset.composite===compSel?'true':'false'}"${compSel?'':' disabled'}
                    title="${esc(T('plugin.mixer.comp_recall_tip','La prochaine transition (Wipe) sera ce volet composé, tel qu\'enregistré'))}"><span class="ctl-led"></span>${esc(T('plugin.mixer.comp_recall','Prochaine transition'))}</button>
                <button type="button" class="ctl-push ctl-push--small" data-cact="share"${compSel?'':' disabled'}
                    title="${esc(T('plugin.mixer.lib_share_tip','Range dans la bibliothèque commune ce volet tel qu\'enregistré dans ce mélangeur (pas le brouillon en cours)'))}">${esc(T('plugin.mixer.lib_share','Verser dans la bibliothèque'))}</button>
                <button type="button" class="ctl-push ctl-push--small ctl-push--danger" data-cact="delete"${compSel?'':' disabled'}>${esc(T('plugin.mixer.comp_delete','Supprimer'))}</button>
                <button type="button" class="ctl-push ctl-push--small" data-cact="close">${esc(T('plugin.mixer.comp_close','Fermer'))}</button>
            </div></div>`;
    }
    function compDestroy(){
        compCtl.forEach(c=>{ try{ c.destroy(); }catch(_){} }); compCtl=[];
        if(compCurves){ try{ compCurves.destroy(); }catch(_){} } compCurves=null;
        if(compFader){ try{ compFader.destroy(); }catch(_){} } compFader=null;
    }
    function compRender(){
        const host=$('#mx-comp'); if(!host) return;
        compDestroy();
        host.innerHTML=`<span class="mx-preset-section-label">${esc(T('plugin.mixer.comp_title','Volets composés'))}</span>${compTilesHtml()}${compOpen&&compDraft?compEditorHtml():''}`;
        const ops=$('#mx-view-ops'); if(ops&&ops.classList) ops.classList.toggle('side-wide', !!(compOpen&&compDraft));
        compBind(host);
        compStart();
    }
    function compBind(host){
        if(!host.querySelectorAll) return;
        host.querySelectorAll('[data-cname]').forEach(b=>b.addEventListener('click',()=>compEdit(b.dataset.cname)));
        host.querySelectorAll('[data-cnew]').forEach(b=>b.addEventListener('click',()=>compEdit(null)));
        host.querySelectorAll('[data-clib]').forEach(b=>b.addEventListener('click',()=>libPick(Number(b.dataset.clib))));
        host.querySelectorAll('[data-lact]').forEach(b=>b.addEventListener('click',()=>libAction(b.dataset.lact)));
        if(!(compOpen&&compDraft)) return;
        host.querySelectorAll('[data-cshape]').forEach(b=>b.addEventListener('click',()=>compShape(b.dataset.cside,b.dataset.cshape)));
        host.querySelectorAll('[data-cflag]').forEach(b=>b.addEventListener('click',()=>compFlag(b.dataset.cside,b.dataset.cflag)));
        host.querySelectorAll('[data-ccolor]').forEach(i=>i.addEventListener('change',()=>{ compDraft[i.dataset.ccolor].border_color=String(i.value||'#ffffff').toLowerCase(); }));
        host.querySelectorAll('[data-cop]').forEach(b=>b.addEventListener('click',()=>compOp(b.dataset.cop)));
        host.querySelectorAll('[data-cact]').forEach(b=>b.addEventListener('click',()=>compAction(b.dataset.cact)));
        const an=host.querySelector('#mx-comp-anim'); if(an&&an.addEventListener) an.addEventListener('click',()=>compAnimSet(!compAnim));
        if(!window.BobiControls) return;
        host.querySelectorAll('.mx-cknob[data-cf]').forEach(el=>{
            const side=el.dataset.cside, f=el.dataset.cf;
            const d=side==='op'
                ? (f==='offset'?{label:['plugin.mixer.comp_offset','Décalage'], min:0, max:0.9, step:0.01, def:0.3, fmt:'pct'}
                               :{label:['plugin.mixer.comp_depth','Profondeur'], min:0.05, max:1, step:0.01, def:0.5, fmt:'pct'})
                : COMP_KNOBS.find(k=>k.f===f);
            if(!d) return;
            const obj=side==='op'?compDraft:compDraft[side];
            const c=window.BobiControls.create('knob', el, {label:T(...d.label), min:d.min, max:d.max, step:d.step, default:d.def,
                value:(obj[f]!=null?obj[f]:d.def), format:wipeFmt(d.fmt), integer:d.fmt==='int'});
            const set=v=>{ obj[f]=v; if(side==='op') compCurvesSync(); };
            c.on('input', set); c.on('change', set);
            c._cf=side+'.'+f; compCtl.push(c);
        });
        const cv=host.querySelector('#mx-comp-curves');
        if(cv&&cv.classList){
            compCurves=window.BobiControls.create('curves', cv, {label:T('plugin.mixer.comp_timeline','Course des deux volets'),
                handles:[{key:'offset', axis:'x', x:compDraft.offset, y:0, xmin:0, xmax:0.9, tone:'2', label:T('plugin.mixer.comp_offset_handle','Départ du second volet')},
                         {key:'depth', axis:'y', x:(1+compDraft.offset)/2, y:compDraft.depth, ymin:0.05, ymax:1, tone:'2', label:T('plugin.mixer.comp_depth_handle','Profondeur du second volet')}]});
            const mv=(r)=>{ if(!r) return; if(r.key==='offset'){ compDraft.offset=r.x; } else compDraft.depth=r.y; compCurvesSync(); compKnobsOpSync(); };
            compCurves.on('input', mv); compCurves.on('change', mv);
            compCurvesSync();
        }
        const sc=host.querySelector('#mx-comp-scrub');
        if(sc&&sc.classList){
            compFader=window.BobiControls.create('fader', sc, {label:T('plugin.mixer.comp_scrub','Position de l\'aperçu'), orientation:'horizontal',
                min:0, max:1, step:0.001, value:compT, format:v=>Math.round(v*100)+'%'});
            const f=v=>{ compT=v; if(compAnim) compAnimSet(false); compDraw(true); };
            compFader.on('input', f); compFader.on('change', f);
        }
    }
    function compCurvesSync(){
        if(!compCurves) return;
        const C=compDraft, pa=[], pb=[];
        for(let i=0;i<=50;i++){ const a=i/50; pa.push([a,a]); pb.push([a,compA2(C,a)]); }
        compCurves.setCurves([{points:pa, tone:'accent'}, {points:pb, tone:'2', dashed:C.op!=='offset'}]);
        const off=C.op==='offset';
        compCurves.showHandle('offset',off); compCurves.showHandle('depth',off);
        compCurves.setHandle('offset',C.offset,0);
        compCurves.setHandle('depth',(1+C.offset)/2,C.depth);
    }
    function compKnobsOpSync(){
        compCtl.forEach(c=>{ if(c._cf==='op.offset') c.set(compDraft.offset); else if(c._cf==='op.depth') c.set(compDraft.depth); });
    }
    function compEdit(name){
        compSel=name&&compLib[name]?name:null;
        compDraft=compSel?compClone(compLib[compSel]):compDefault();
        ['a','b'].forEach(sd=>{ compDraft[sd]=Object.assign({}, WIPE_DEF, compDraft[sd]||{}); });
        compOpen=true; compRender();
    }
    function compOpenFromDesk(){ sideSecSet('transitions'); if(preset.composite) compEdit(preset.composite); }
    function compShape(side,key){
        const w=compDraft[side]; if(!w) return;
        if(key in MX_LEGACY_ANGLES){ w.direction='linear'; w.angle=MX_LEGACY_ANGLES[key]; } else w.direction=key;
        $all(`[data-cshape][data-cside="${side}"]`).forEach(b=>b.setAttribute('aria-checked',shapeOn(b.dataset.cshape,w.direction,w.angle)?'true':'false'));
        compCtl.forEach(c=>{ if(c._cf===side+'.angle') c.set(w.angle); });
        compDraw(true);
    }
    function compFlag(side,f){
        const w=compDraft[side]; if(!w) return; w[f]=!w[f];
        $all(`[data-cflag="${f}"][data-cside="${side}"]`).forEach(b=>b.setAttribute('aria-pressed',w[f]?'true':'false'));
        compDraw(true);
    }
    function compOp(op){
        compDraft.op=op;
        $all('[data-cop]').forEach(b=>b.setAttribute('aria-checked',b.dataset.cop===op?'true':'false'));
        const k=$('#mx-comp-opknobs'); if(k) k.hidden=op!=='offset';
        compCurvesSync(); compDraw(true);
    }
    function compAnimSet(on){
        compAnim=!!on; compT0=0;
        const b=$('#mx-comp-anim'); if(b) b.setAttribute('aria-pressed',compAnim?'true':'false');
        compStart();
    }
    function compBody(){
        const C=compDraft, part=w=>{ const o={}; Object.keys(WIPE_DEF).forEach(f=>{ if(f!=='alternate') o[f]=(w[f]!=null)?w[f]:WIPE_DEF[f]; }); return o; };
        return {op:C.op, offset:C.offset, depth:C.depth, a:part(C.a), b:part(C.b)};
    }
    async function compPost(path,body){
        if(VMID==null) return null;
        try{
            const r=await fetch(`/api/containers/${VMID}/plugin/wipe/composite/${path}`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(meBody('wipe/composite/'+path,body))});
            let j={}; try{ j=await r.json(); }catch(_){}
            if(!r.ok) throw new Error((j&&j.error)||('HTTP '+r.status));
            clearError(); return j||{};
        }catch(e){ showError(T('plugin.mixer.comp_err','Volet composé : {msg}').replace('{msg}',e.message)); return null; }
    }
    async function compAction(act){
        if(act==='close'){ compOpen=false; compSel=null; compDraft=null; compRender(); return; }
        if(act==='save'){
            const inp=$('#mx-comp-name'), nm=((inp&&inp.value)||'').trim();
            if(!nm){ showError(T('plugin.mixer.comp_need_name','Donnez un nom au volet composé.')); return; }
            const j=await compPost('save',Object.assign({name:nm},compBody())); if(!j) return;
            compSel=j.name||nm; compLib[compSel]=j.composite||compBody();
            TOAST(T('plugin.mixer.comp_saved','« {name} » enregistré').replace('{name}',compSel));
            await compLoad(); return;
        }
        if(act==='share'){ await compShare(); return; }
        if(act==='recall'&&compSel){
            const j=await compPost('recall',{name:compSel}); if(!j) return;
            preset.mode='wipe'; preset.composite=compSel; presetApplyToUi(); compRender(); return;
        }
        if(act==='delete'&&compSel){
            const j=await compPost('delete',{name:compSel}); if(!j) return;
            if(preset.composite===compSel){ preset.composite=null; presetApplyToUi(); }
            delete compLib[compSel]; compOpen=false; compSel=null; compDraft=null; await compLoad();
        }
    }
    // Animation : une transition de 2,4 s puis une pause, en boucle, tant que la rubrique est visible.
    function compVisible(){ const h=$('#mx-comp'); return !!(h&&!h.hidden&&h.offsetParent!==null&&(sideOpen||view==='settings')&&sideSecCur()==='transitions'); }
    function compStart(){ if(!compRaf&&typeof requestAnimationFrame==='function') compRaf=requestAnimationFrame(compTick); }
    function compTick(now){
        compRaf=0;
        if(compTicking||!EL) return;
        compTicking=true;
        try{
            if(!compVisible()) return;          // rubrique cachée : on s'arrête, compRender relance
            if(compAnim){ if(!compT0) compT0=now; compT=Math.min(1,(((now-compT0)/2400)%1.35)); if(compFader) compFader.set(compT); }
            compDraw(false);
            compRaf=requestAnimationFrame(compTick);
        } finally { compTicking=false; }
    }
    let compFrame=0;
    function compDraw(force){
        compFrame++;
        if(compOpen&&compDraft){
            const r=$('[data-cpv="r"]'), m=compMix(compT,compDraft,192,108);
            compPaint(r,m);
            compPaint($('[data-cpv="a"]'), compMasks(compT,compDraft.a,128,72));
            compPaint($('[data-cpv="b"]'), compMasks(m.a2,compDraft.b,128,72));
            if(compCurves) compCurves.setPlayhead(compT);
        }
        if(force||compFrame%4===0){
            $all('[data-cname]').forEach(b=>{ const C=compLib[b.dataset.cname]; if(!C||!b.querySelector) return;
                const cv=b.querySelector('canvas'); if(cv) compPaint(cv, compMix(compT,Object.assign({},C,{a:Object.assign({},WIPE_DEF,C.a),b:Object.assign({},WIPE_DEF,C.b)}),96,54)); });
            $all('[data-clib]').forEach(b=>{ const C=libDoc(libSaves.find(x=>x.id===Number(b.dataset.clib))); if(!C||!b.querySelector) return;
                const cv=b.querySelector('canvas'); if(cv) compPaint(cv, compMix(compT,Object.assign({},C,{a:Object.assign({},WIPE_DEF,C.a),b:Object.assign({},WIPE_DEF,C.b)}),96,54)); });
        }
    }

    // ─── Panneau latéral ──────────────────────────────────
    function sideHtml(s){
        return `<div class="mx-side-head">
                <span class="mx-side-title">${esc(T('plugin.mixer.side_title','Réglages'))}</span>${sideScopeHtml()}
                <button type="button" class="ctl-push ctl-push--small" onclick="__mx.sideClose()" aria-label="${esc(T('plugin.mixer.side_close','Fermer les réglages'))}">✕</button>
            </div>
            ${sideTabsHtml()}
            ${sideSecsHtml(s)}`;
    }
    // SETTINGS of the transition block (0.23.81), for the « Réglages » tab page only (TRANS zone): type,
    // next transition, duration, linked M/E, wipe shape and direction — never CUT, AUTO, T-bar nor bus
    // keys. Same handlers and data-* as the block (they refresh every copy), but NO id: the block stays
    // rendered (hidden) in Exploitation while the tab is shown. It acts on meCur, the M/E of the zone.
    function transSettingsHtml(s){
        const modes=MX_MODE_TYPES.map(m=>`<button type="button" class="ctl-bus ctl-bus--panel" data-bus="dis" data-mode="${m.key}"
                role="radio" aria-checked="false" onclick="__mx.modeIconClick('${m.key}')"><span class="ctl-bus-cap">${esc(T('plugin.mixer.mode_'+m.key,m.label))}</span></button>`).join('');
        const next=targetTypes().map(t=>`<button type="button" class="ctl-bus ctl-bus--panel" data-bus="dsk" data-target="${t.key}" aria-pressed="false"
                aria-label="${esc(T('plugin.mixer.next_aria','Transition suivante : {l}').replace('{l}',t.label))}" onclick="__mx.targetToggle('${t.key}')">
                <span class="ctl-bus-cap">${esc(t.label)}</span></button>`).join('');
        const dur=s.default_dissolve_ms||0;
        return `
                <div class="mx-set-trans" data-set-trans="${meCur}">
                <div class="mx-set-trow"><span class="mx-preset-section-label">${esc(T('plugin.mixer.sec_type','Type'))}</span>
                    <div class="mx-modes" role="radiogroup" aria-label="${esc(T('plugin.mixer.sec_type','Type'))}">${modes}</div></div>
                <div class="mx-set-trow"><span class="mx-preset-section-label">${esc(T('plugin.mixer.set_trans_next','Transition suivante'))}</span>
                    <div class="mx-next" role="group">${next}</div></div>
                <div class="mx-set-trow"><span class="mx-preset-section-label">${esc(T('plugin.mixer.duration','Durée'))}</span>
                    <div class="mx-take-row">
                    <label class="ctl-readout ctl-readout--panel mx-dur" title="${esc(frameRate?T('plugin.mixer.duration_si_tip','Durée en secondes:images (« 1:12 »), ou un nombre d\'images'):T('plugin.mixer.duration_ms','Durée (ms)'))}">
                        <input type="text" inputmode="numeric" data-set-dur value="${esc(frameRate?fmtDur(dur):String(dur))}"
                            aria-label="${esc(T('plugin.mixer.set_trans_dur_aria','Durée de la transition du M/E {k}').replace('{k}',meCur))}" onchange="__mx.dissolveMsCommit(this)"><span class="ctl-unit">${frameRate?'s:im':'ms'}</span></label>${
                    nMes>1?meLinkedHtml(meCur):''}</div></div>
                <div class="mx-wipe-controls mx-set-trow" hidden><span class="mx-preset-section-label">${esc(T('plugin.mixer.set_trans_wipe','Forme et sens du volet'))}</span>
                    ${wipeIconsHtml()}<span data-set-dirmodes>${dirModesHtml(preset.wipe.reverse,preset.wipe.alternate,m=>`data-dirmode="${m}" onclick="__mx.dirModeSet('${m}')"`)}</span></div>
                </div>`;
    }
    // The settings sections themselves (0.23.80): ONE rendering, mounted either in the Exploitation
    // side panel or in the full-screen « Réglages » tab — never both at once (same ids, same handlers).
    function sideSecsHtml(s,inTab){
        const ovlOn=s.overlay_enabled, ovlUrl=s.overlay_url||'';
        return `<section class="mx-side-sec" data-sec="keyers" id="mx-side-keyer"${sideSecHidden('keyers')}>${sideKeyerHtml(s)}</section>
            <section class="mx-side-sec" data-sec="outputs" id="mx-side-outputs"${sideSecHidden('outputs')}>${sideOutputsHtml(s)}</section>${
            lkEngine?`<section class="mx-side-sec" data-sec="links" id="mx-side-links"${sideSecHidden('links')}>${sideLinksHtml()}</section>`:''}${
            // « Allumage auto » (0.23.81): a full-screen page — the Réglages tab only, never the side panel
            // (a list of every layer beside a grid of 20+ sources does not fit there; its keyer pages link to it).
            inTab&&kfEngineOn()?`<section class="mx-side-sec" data-sec="autoon" id="mx-side-autoon"${sideSecHidden('autoon')}>${autoSecHtml()}</section>`:''}
            <section class="mx-side-sec" data-sec="transitions"${sideSecHidden('transitions')}>
                <span class="mx-preset-section-label">${esc(T('plugin.mixer.sec_transition','Transition'))}</span>${inTab?transSettingsHtml(s):''}
                <div id="mx-wipe-soft" class="mx-wipe-controls" hidden><div class="mx-wknob" data-wf="softness"></div></div>
                ${wipeSettingsHtml()}
                <div id="mx-comp" class="mx-wipe-controls mx-comp" hidden></div>
                ${inTab?'':`<p class="meta mx-wipe-hint" id="mx-wipe-hint">${esc(T('plugin.mixer.wipe_hint2','Douceur du volet : choisissez le type Wipe dans le bloc transition.'))}</p>`}
            </section>
            ${dskEngine?(dsks.length?`<section class="mx-side-sec" data-sec="dsk" id="mx-side-dsk"${sideSecHidden('dsk')}>${sideKeyerHtml(s,true)}</section>`:''):`<section class="mx-side-sec mx-overlay-box" data-sec="dsk"${sideSecHidden('dsk')}>
                <span class="mx-preset-section-label">${esc(T('plugin.mixer.side_dsk','Habillage (DSK)'))}</span>
                <div class="row">
                <label for="mx-overlay-url" class="meta" style="font-size:0.85em">${esc(T('plugin.mixer.dsk_url','URL DSK :'))}</label>
                <input id="mx-overlay-url" type="text" value="${esc(ovlUrl)}" placeholder="https://…">
                <button type="button" class="btn btn-blue" onclick="__mx.applyOverlayUrl()">${esc(T('plugin.mixer.apply','Appliquer'))}</button>
            </div>${ovlUrl?`<div class="mx-dsk-preview-wrap">
                <div class="mx-dsk-preview-label"><span>${esc(T('plugin.mixer.dsk_preview','Aperçu DSK'))}</span>
                    <span class="mx-dsk-preview-status${ovlOn?' on':''}"></span></div>
                <img class="mx-dsk-preview" id="mx-dsk-preview-img" alt="${esc(T('plugin.mixer.dsk_preview','Aperçu DSK'))}"></div>`
            :`<div class="mx-dsk-preview-wrap mx-dsk-preview-empty">${esc(T('plugin.mixer.dsk_none',"Pas d'URL DSK configurée."))}</div>`}</section>`}
            <section class="mx-side-sec mx-tally-box" data-sec="tally"${sideSecHidden('tally')}>
                <span class="mx-preset-section-label">${esc(T('plugin.mixer.sec_tally','Tally'))}</span>
                <div class="palette-field-check">
                    <label for="mx-tally-emit"><input type="checkbox" class="ios-toggle" id="mx-tally-emit"
                        onchange="__mx.tallySet('tally_emit', this.checked)">
                        ${esc(T('plugin.mixer.tally_emit',"Émettre le tally des sources à l'image (keyers compris)"))}</label>
                </div>
                <div class="palette-field-check" id="mx-tally-force-row">
                    <label for="mx-tally-force"><input type="checkbox" class="ios-toggle" id="mx-tally-force"
                        onchange="__mx.tallySet('tally_force', this.checked)">
                        ${esc(T('plugin.mixer.tally_force',"Émettre même si ma sortie n'est pas à l'antenne"))}</label>
                </div>
                <div class="mx-tally-field" id="mx-tally-map-field">
                    <span class="mx-tally-titre">${esc(T('plugin.mixer.tally_map','Couleur émise par bus'))}</span>
                    ${tallyMapHtml()}
                </div>
                <div class="mx-tally-field" id="mx-tally-lv-field">
                    <span class="mx-tally-titre">${esc(T('plugin.mixer.tally_levels','Niveaux de tally émis'))}</span>
                    <div id="mx-tally-levels"></div>
                </div>
            </section>`;
    }
    // Rubriques du panneau (demande de l'utilisateur, 0.23.17) : on RAPPELLE un type de réglage, on
    // ne fait plus défiler une pile. Les motifs de volet restent au bloc transition, pas ici.
    function sideSections(){
        const all=[['keyers',T('plugin.mixer.side_sec_keyers','Keyers')],['dsk',T('plugin.mixer.side_sec_dsk','DSK')],
            ['outputs',T('plugin.mixer.side_sec_outputs','Sorties')]].concat(lkEngine?[['links',T('plugin.mixer.side_sec_links','Liens')]]:[],
            [['transitions',T('plugin.mixer.side_sec_transitions','Transitions')],
            ['tally',T('plugin.mixer.side_sec_tally','Tally')]]);
        // Moteur à DSK (0.23.52) sans DSK déployé : pas de rubrique DSK.
        const lst=(dskEngine&&!dsks.length)?all.filter(x=>x[0]!=='dsk'):all;
        return keyers.length?lst:lst.filter(x=>x[0]!=='keyers'&&(x[0]!=='outputs'||outs));
    }
    function sideSecCur(){ if(view==='settings'&&sideSec==='autoon') return 'autoon';     // tab-only page (0.23.81)
        const l=sideSections().map(x=>x[0]); return l.includes(sideSec)?sideSec:l[0]; }
    // Plusieurs M/E (0.23.79) : l'en-tête du panneau dit CE QUE l'on règle — « M/E k » pour les
    // rubriques qui suivent le M/E du pupitre (Keyers, Sorties : sa matrice, Transitions), « tout le
    // mélangeur » pour les rubriques communes (DSK, Liens, Tally). 1 M/E : rien, écran inchangé.
    const SIDE_GLOBAL=['dsk','links','tally'];
    function sideScope(){
        const all=SIDE_GLOBAL.includes(sideSecCur());
        return {all, key:all?'all':String(meCur),
            txt:all?T('plugin.mixer.side_scope_all','tout le mélangeur'):'M/E '+meCur,
            tip:all?T('plugin.mixer.side_scope_all_tip','Ces réglages valent pour tout le mélangeur')
                :T('plugin.mixer.side_scope_me_tip','Ces réglages s\'appliquent au M/E {k}').replace('{k}',meCur)};
    }
    function sideScopeHtml(){
        if(!(nMes>1)) return '';
        const v=sideScope();
        return `<span class="ctl-bus-lab ctl-bus-lab--tag mx-side-scope${v.all?' mx-side-scope--all':''}" id="mx-side-scope" data-scope="${v.key}" title="${esc(v.tip)}">${esc(v.txt)}</span>`;
    }
    function sideScopeSync(){
        const el=nMes>1?$('#mx-side-scope'):null; if(!el) return;
        const v=sideScope();
        el.textContent=v.txt; el.setAttribute('title',v.tip); el.setAttribute('data-scope',v.key);
        el.classList.toggle('mx-side-scope--all',v.all);
    }
    function sideSecHidden(sec){ return sideSecCur()===sec?'':' hidden'; }
    // Rubriques = `.ctl-segtabs` du catalogue (pastille qui glisse jusqu'à la rubrique, choisie par
    // l'utilisateur le 28/10) : `--n` rubriques, `--i` la courante.
    function sideTabsHtml(){
        const cur=sideSecCur(), secs=sideSections(), i=Math.max(0,secs.findIndex(x=>x[0]===cur));
        return `<div class="ctl-segtabs mx-side-tabs" role="tablist" style="--n:${secs.length};--i:${i}" aria-label="${esc(T('plugin.mixer.side_title','Réglages'))}"><span class="ctl-segtabs-ind" aria-hidden="true"></span>${
            secs.map(([k,l])=>`<button type="button" class="ctl-segtab${k===cur?' on':''}" role="tab" data-sec="${k}"
                aria-selected="${k===cur}" onclick="__mx.sideSecSet('${k}')">${esc(l)}</button>`).join('')}</div>`;
    }
    // ─── « RÉGLAGES » TAB, FULL SCREEN (0.23.80, variant A chosen by Cyril on 29/11) ─────────────────
    // « Simple access, always at the same place »: a fixed column of zones on the left — one group per
    // M/E (TRANS, KEY 1..n), « Aval » (DSK 1..n), « Sorties » (one key per output), « Tout le mélangeur »
    // (links and tables, tally, structure ↻) — and the page of the zone on the right. The page is NOT a
    // second form: it is sideSecsHtml(), the very sections of the Exploitation side panel, mounted here
    // while this tab is shown (and only then: same ids, same handlers, same calls). The zone sets what
    // the panel would set (M/E aimed at, section, keyer, DSK); the desk's own values are put aside on
    // entering the tab and given back on leaving it, so the Exploitation view never moves.
    // « Suivre le pupitre » (preference of THIS station, on by default): touching a keyer, a transition
    // or a DSK on the desk makes the tab show its page.
    let setZone=null, setFollow=true, setSaved=null, setNavLast='';
    try { const z=JSON.parse(localStorage.getItem('mx-set-zone')||'null'); if(z&&typeof z==='object'&&typeof z.p==='string') setZone=z; } catch (_) {}
    try { setFollow=localStorage.getItem('mx-set-follow')!=='0'; } catch (_) {}
    const SET_SEC={trans:'transitions', key:'keyers', dsk:'dsk', out:'outputs', outlist:'outputs', links:'links', autoon:'autoon', tally:'tally'};
    function setMeKeyers(k){ const d=meDoc(k); return (d&&Array.isArray(d.keyers))?d.keyers:(k===1?keyers:[]); }
    function setDsks(){ return (meRaw&&Array.isArray(meRaw.dsks))?meRaw.dsks:dsks; }
    function setOuts(){ return (meRaw&&Array.isArray(meRaw.outputs))?meRaw.outputs:(outs||[]); }
    const setAuto=x=>!!(x&&x.follow&&Array.isArray(x.follow_sources)&&x.follow_sources.length);
    // Zones, in their fixed order: M/E 1..n, Aval, Sorties, Tout le mélangeur.
    function setGroups(){
        const g=[];
        for(let k=1;k<=nMes;k++){
            const ks=setMeKeyers(k);
            g.push({id:'me'+k, label:'M/E '+k, me:k, air:nMes>1&&meAirOf(k), keys:[{p:'trans', me:k, lab:'TRANS'}].concat(
                ks.map((x,i)=>({p:'key', me:k, k:i+1, lab:'KEY'+(i+1), air:!!(x&&x.active), auto:setAuto(x)})))});
        }
        const dskE=!!(meRaw&&Array.isArray(meRaw.dsks))||dskEngine;
        if(dskE){ const ds=setDsks(); if(ds.length) g.push({id:'dsk', label:T('plugin.mixer.set_grp_dsk','Aval'),
                keys:ds.map((x,j)=>({p:'dsk', k:j+1, lab:'DSK'+(j+1), air:!!(x&&x.active), auto:setAuto(x)}))}); }
        else g.push({id:'dsk', label:T('plugin.mixer.set_grp_dsk','Aval'), keys:[{p:'dsk', k:1, lab:'DSK', air:!!(meRaw&&meRaw.overlay_enabled)}]});
        const lkE=!!(meRaw&&Array.isArray(meRaw.links))||lkEngine;
        const os=setOuts();
        // Sorties (0.23.81): one key per M/E (its layer × output matrix), then « Liste ↻ » (the output list:
        // add, rename, remove, source M/E, PVW — mixer-wide, applied by redeploying). An engine without
        // configurable outputs (fixed PGM / CLEAN) has the M/E 1 matrix only.
        if(os.length) g.push({id:'out', label:T('plugin.mixer.set_grp_out','Sorties'), keys:Array.from({length:nMes},(_,j)=>({p:'out', me:j+1, lab:'M/E '+(j+1)}))
            .concat([{p:'outlist', lab:T('plugin.mixer.set_out_list','Liste ↻'), wide:true}])});
        else if(setMeKeyers(1).length) g.push({id:'out', label:T('plugin.mixer.set_grp_out','Sorties'), keys:[{p:'out', me:1, lab:'M/E 1'}]});
        g.push({id:'all', label:T('plugin.mixer.set_grp_all','Tout le mélangeur'), keys:(lkE?[{p:'links', lab:T('plugin.mixer.set_links','Liens et tables'), wide:true}]:[]).concat(
            kfEngineOn()?[{p:'autoon', lab:T('plugin.mixer.set_autoon','Allumage auto'), wide:true}]:[],
            [{p:'tally', lab:T('plugin.mixer.sec_tally','Tally'), wide:true}, {p:'struct', lab:T('plugin.mixer.set_struct','Structure ↻'), wide:true}])});
        return g;
    }
    const setSame=(a,b)=>!!(a&&b&&a.p===b.p&&(a.me||0)===(b.me||0)&&(a.k||0)===(b.k||0));
    // The zone shown: the one chosen (or followed) if it still exists, else KEY 1 of M/E 1, else the first.
    function setZoneCur(){
        const all=[].concat(...setGroups().map(g=>g.keys));
        return all.find(x=>setSame(x,setZone))||all.find(x=>x.p==='key'&&x.me===1&&x.k===1)||all[0]||{p:'tally'};
    }
    function setKeyHtml(z,cur){
        const on=setSame(z,cur), tip=[z.lab].concat(z.air?[T('plugin.mixer.set_air','à l\'antenne')]:[], z.auto?[T('plugin.mixer.set_auto','automatique selon la source')]:[]).join(' · ');
        return `<button type="button" class="ctl-push ctl-push--nav${z.wide?' ctl-push--nav-wide':''}" data-set-p="${z.p}"${z.me?` data-set-me="${z.me}"`:''}${z.k?` data-set-k="${z.k}"`:''}
            ${on?'aria-current="page" ':''}title="${esc(tip)}" aria-label="${esc(tip)}" onclick="__mx.setGo(${esc(JSON.stringify({p:z.p, me:z.me, k:z.k}))})"><span class="ctl-push__lab">${esc(z.lab)}</span>${
            z.air?'<span class="ctl-push__air" aria-hidden="true"></span>':''}${z.auto?'<span class="ctl-push__auto" aria-hidden="true">A</span>':''}</button>`;
    }
    function setNavKeysHtml(){
        const cur=setZoneCur();
        return setGroups().map(g=>`<div class="mx-set-grp" data-set-grp="${g.id}"><span class="mx-set-grp-lab">${esc(g.label)}${g.air?`<span class="ctl-push__air" aria-hidden="true"></span>`:''}</span>
            <div class="mx-set-keys">${g.keys.map(z=>setKeyHtml(z,cur)).join('')}</div></div>`).join('');
    }
    function setNavHtml(){
        return `<nav class="mx-set-nav" aria-label="${esc(T('plugin.mixer.set_nav','Zones de réglage'))}">
            <label class="mx-set-follow"><input type="checkbox" class="ios-toggle" id="mx-set-follow"${setFollow?' checked':''} onchange="__mx.setFollowSet(this.checked)">
                ${esc(T('plugin.mixer.set_follow','Suivre le pupitre'))}</label>
            <div class="mx-set-nav-keys" id="mx-set-nav-keys">${setNavKeysHtml()}</div>
            <div class="mx-set-legend">
                <span><span class="ctl-push ctl-push--nav mx-set-legend-key" aria-current="page" aria-hidden="true"></span>${esc(T('plugin.mixer.set_leg_page','page affichée'))}</span>
                <span><span class="ctl-push__air mx-set-legend-dot" aria-hidden="true"></span>${esc(T('plugin.mixer.set_leg_air','à l\'antenne'))}</span>
                <span><b class="ctl-push__auto mx-set-legend-auto" aria-hidden="true">A</b>${esc(T('plugin.mixer.set_leg_auto','automatique selon la source'))}</span>
            </div></nav>`;
    }
    // Title, scope (« M/E k » / « tout le mélangeur », as the side panel says it — only with several
    // M/E) and trail « M/E 1 › Keyer 1 ».
    function setHead(z){
        const all=T('plugin.mixer.set_grp_all','Tout le mélangeur'), aval=T('plugin.mixer.set_grp_dsk','Aval'), so=T('plugin.mixer.set_grp_out','Sorties');
        const r={trans:[T('plugin.mixer.sec_transition','Transition'),'M/E '+z.me],
            key:[T('plugin.mixer.set_keyer','Keyer {n}').replace('{n}',z.k),'M/E '+z.me],
            dsk:[dskEngine?T('plugin.mixer.dsk_name','DSK {n}').replace('{n}',z.k):'DSK',aval],
            out:[T('plugin.mixer.set_out_me','Sorties du M/E {k}').replace('{k}',z.me||1),so,'M/E '+(z.me||1)],
            outlist:[T('plugin.mixer.set_out_list_t','Liste des sorties'),so,T('plugin.mixer.set_out_list','Liste ↻')],
            links:[T('plugin.mixer.set_links','Liens et tables'),all], autoon:[T('plugin.mixer.set_autoon','Allumage auto'),all], tally:[T('plugin.mixer.sec_tally','Tally'),all],
            struct:[T('plugin.mixer.set_struct_t','Structure'),all]}[z.p]||['',''];
        const scopeAll=['dsk','outlist','links','autoon','tally','struct'].includes(z.p);
        const scope=nMes>1?(scopeAll?T('plugin.mixer.side_scope_all','tout le mélangeur'):'M/E '+(z.me||1)):'';
        const tip=scopeAll?T('plugin.mixer.side_scope_all_tip','Ces réglages valent pour tout le mélangeur')
            :T('plugin.mixer.side_scope_me_tip','Ces réglages s\'appliquent au M/E {k}').replace('{k}',z.me||1);
        return `<div class="mx-set-head"><h3 class="mx-set-title">${esc(r[0])}</h3>${scope?`<span class="ctl-bus-lab ctl-bus-lab--tag mx-side-scope${scopeAll?' mx-side-scope--all':''}" data-scope="${scopeAll?'all':z.me}" title="${esc(tip)}">${esc(scope)}</span>`:''}</div>
            <div class="mx-set-crumb meta" id="mx-set-crumb">${esc(r[1])} › ${esc(r[2]||r[0])}</div>`;
    }
    function setStructHtml(){
        const can=canDo('containers.deploy');
        return `<section class="mx-set-struct">
            <p class="meta">${esc(T('plugin.mixer.set_struct_help','Nombre de M/E, de keyers, de DSK et d\'entrées : l\'assistant les règle. ↻ redémarre le mélangeur : l\'antenne est coupée quelques secondes.'))}</p>
            ${can?`<button type="button" class="ctl-push" onclick="__mx.wizOpen()">${esc(T('plugin.mixer.set_struct_open','Ouvrir l\'assistant'))}</button>`
                :`<p class="meta">${esc(T('plugin.mixer.set_struct_denied','Réservé aux utilisateurs qui peuvent déployer.'))}</p>`}</section>`;
    }
    function settingsHtml(s){
        const z=setZoneCur(), st=z.p==='struct';
        return `<div class="mx-set">${setNavHtml()}
            <div class="mx-set-page" id="mx-set-page" data-set-p="${z.p}">${setHead(z)}
                <div class="mx-set-secs"${st?' hidden':''}>${sideSecsHtml(s,true)}</div>${st?setStructHtml():''}</div></div>`;
    }
    // Apply a zone to what the sections read (M/E aimed at, section, keyer, DSK). Tab shown only.
    function setApply(z){
        if(z.me&&z.me!==meCur&&z.me<=nMes){ meCur=z.me; rowPrefs=rowPrefsLoad(); }
        if(SET_SEC[z.p]) sideSec=SET_SEC[z.p];
        if(z.p==='key') sideKeyer=Math.max(0,z.k-1);
        if(z.p==='dsk') sideDsk=Math.max(0,z.k-1);
    }
    function setEnter(){
        if(!setSaved) setSaved={meCur, sideSec, sideKeyer, sideDsk, busPage};
        setApply(setZoneCur());
    }
    function setLeave(){
        const v=setSaved; setSaved=null; if(!v) return;
        if(v.meCur!==meCur){ meCur=Math.min(nMes,v.meCur); rowPrefs=rowPrefsLoad(); }
        sideSec=v.sideSec; sideKeyer=v.sideKeyer; sideDsk=v.sideDsk; busPage=v.busPage;
    }
    function setRerender(){ if(meRaw){ state=meView(meRaw,meCur); renderEditor(state); } else if(state) renderEditor(state); }
    function setGo(z){
        if(!z||typeof z.p!=='string') return;
        setZone={p:z.p}; ['me','k'].forEach(f=>{ if(z[f]!=null) setZone[f]=z[f]; });
        try { localStorage.setItem('mx-set-zone', JSON.stringify(setZone)); } catch (_) {}
        if(view!=='settings') return;
        setApply(setZoneCur());
        setRerender();
        if(z.p==='trans'&&VMID!=null) libLoad();
    }
    function setFollowSet(on){ setFollow=!!on; try { localStorage.setItem('mx-set-follow', setFollow?'1':'0'); } catch (_) {} }
    // A touch on the desk (Exploitation, this station): the zone it belongs to, or null (bus keys, …).
    function deskZone(t){
        if(!t||!t.closest) return null;
        const bank=t.closest('[data-me-bank]'), num=(el,a)=>parseInt(el.getAttribute(a),10);
        if(bank){
            const k=num(bank,'data-me-bank'), ka=t.closest('[data-me-kair]');
            if(ka) return {p:'key', me:k, k:num(ka,'data-me-kair')+1};
            return t.closest('[data-me-target],[data-me-linked],.btn-dissolve,.btn-cut')?{p:'trans', me:k}:null;
        }
        const ky=t.closest('[data-kact][data-k]');
        if(ky){ const i=num(ky,'data-k'); return i<keyers.length?{p:'key', me:meCur, k:i+1}:{p:'dsk', k:i-keyers.length+1}; }
        const d=t.closest('[data-dact][data-d]');
        if(d) return {p:'dsk', k:num(d,'data-d')+1};
        if(t.closest('#mx-dsk-toggle-btn')) return {p:'dsk', k:1};
        if(t.closest('.mx-take-main,#mx-tbar,[data-me-linked]')) return {p:'trans', me:meCur};
        return null;
    }
    function onDeskClick(ev){ deskTouch(ev&&ev.target); }
    function deskTouch(t){
        if(!setFollow||view!=='ops') return;
        const z=deskZone(t); if(z) setGo(z);
    }
    // Part of the outputs section shown (0.23.81): in the tab, the M/E page has the matrix only and
    // « Liste ↻ » the list only (with « PVW basé sur »); the side panel keeps both, as before.
    function outPart(){ return view==='settings'?(setZoneCur().p==='outlist'?'list':'matrix'):null; }
    // Live state (no full rebuild): the keys' lamps follow, redrawn only when they changed.
    function setNavSync(){
        if(view!=='settings') return;
        const el=$('#mx-set-nav-keys'); if(!el) return;
        const h=setNavKeysHtml(); if(h!==setNavLast){ el.innerHTML=h; setNavLast=h; }
    }
    function sideSecSet(sec){
        sideSec=sec;
        try { localStorage.setItem('mx-side-sec', sec); } catch (_) {}
        const cur=sideSecCur();
        $all('.mx-side-tabs [data-sec]').forEach(b=>{ const a=b.dataset.sec===cur; b.classList.toggle('on',a); b.setAttribute('aria-selected',a?'true':'false'); });
        const bar=$('.mx-side-tabs'); if(bar&&bar.style&&bar.style.setProperty) bar.style.setProperty('--i', String(Math.max(0,sideSections().findIndex(x=>x[0]===cur))));
        $all('.mx-side-sec[data-sec]').forEach(x=>{ x.hidden=x.dataset.sec!==cur; });
        sideScopeSync();
        sideSet(true);
        if(cur==='transitions'&&VMID!=null) libLoad();      // bibliothèque commune : un autre mélangeur a pu y verser
    }
    // Sorties : MATRICE keyers × sorties (variante choisie par l'utilisateur le 28/10, « comme une
    // grille de routage »). Une COLONNE par sortie, décrite ici : ajouter une sortie (un 2e PGM, un
    // AUX…) = ajouter une entrée. `kact`/`field` = geste et champ du keyer qui basculent le point de
    // croisement ; sans `kact`, la sortie porte TOUS les keyers à l'antenne (point fixe, allumé).
    const MX_OUTPUTS=[{id:'pgm', label:'PGM'},
                      {id:'clean', label:'CLEAN', kact:'clean', field:'clean'}];
    let xpInputs=[];   // noms des entrées, pour la sous-ligne « type · source » (busRefresh les tient à jour)
    function xpSub(k){
        if(k.type==='web') return kTypeLabel(k.type)+(k.url?' · '+k.url:'');
        const t=kTypeLabel(k.type).replace(/\s*\(.*\)$/,''), src=k.input!=null?((meOf(k.input)||isBlack(k.input))?srcName(k.input):`#${k.input+1} ${xpInputs[k.input]||T('plugin.mixer.unwired','non câblé')}`):'';
        return src?`${t} · ${src}`:t;
    }
    function sideOutputsHtml(s){
        if(s&&s.inputs) xpInputs=s.inputs;
        const part=outPart();
        if(outs) return part==='list'?outputsPvwHtml(true)+outputsShapeHtml():part==='matrix'?outputsMatrixHtml():outputsMatrixHtml()+outputsShapeHtml();
        if(!keyers.length) return '';
        const th=MX_OUTPUTS.map(o=>`<th scope="col">${esc(o.label)}</th>`).join('');
        const cell=(o,k,i)=>{
            if(!o.kact) return `<td><button type="button" class="ctl-push ctl-push--led ctl-push--small mx-xp" aria-pressed="true" disabled
                title="${esc(T('plugin.mixer.out_always','{o} porte toujours les keyers à l\'antenne').replace('{o}',o.label))}"><span class="ctl-led"></span></button></td>`;
            if(legacyEngine) return `<td><span class="meta" title="${esc(T('plugin.mixer.k_clean_legacy','Moteur trop ancien'))}">—</span></td>`;
            return `<td><button type="button" role="switch" class="ctl-push ctl-push--led ctl-push--small mx-xp" data-kact="${o.kact}" data-k="${i}"
                aria-pressed="${k[o.field]?'true':'false'}" aria-label="${esc(kName(i)+' → '+o.label)}"
                title="${esc(T('plugin.mixer.out_toggle','{k} sur la sortie {o}').replace('{k}',kName(i)).replace('{o}',o.label))}"><span class="ctl-led"></span></button></td>`;
        };
        // DSK (0.23.52) : au PGM quand ils sont à l'antenne, JAMAIS sur le CLEAN (prélevé avant eux).
        const dcell=(o)=>`<td><button type="button" class="ctl-push ctl-push--led ctl-push--small mx-xp" aria-pressed="${o.kact?'false':'true'}" disabled
                title="${esc(o.kact?T('plugin.mixer.out_dsk_never','Un DSK n\'est jamais sur la sortie {o}').replace('{o}',o.label)
                    :T('plugin.mixer.out_always','{o} porte toujours les keyers à l\'antenne').replace('{o}',o.label))}"><span class="ctl-led"></span></button></td>`;
        const rows=keyers.map((k,i)=>`<tr><th scope="row"><span class="mx-xp-k">${esc(kName(i))}</span><span class="mx-xp-sub" data-xp-sub="${i}">${esc(xpSub(k))}</span></th>${
            MX_OUTPUTS.map(o=>cell(o,k,i)).join('')}</tr>`).join('')
            + dsks.map((k,j)=>{ const i=keyers.length+j; return `<tr><th scope="row"><span class="mx-xp-k">${esc(kName(i))}</span><span class="mx-xp-sub" data-xp-sub="${i}">${esc(xpSub(k))}</span></th>${
                MX_OUTPUTS.map(dcell).join('')}</tr>`; }).join('');
        return `<span class="mx-preset-section-label">${esc(T('plugin.mixer.out_title','Sorties des keyers'))}</span>
            <p class="meta">${esc(T('plugin.mixer.out_help','Le PGM porte tous les keyers à l\'antenne ; la sortie CLEAN, seulement ceux allumés ici.'))}</p>
            <table class="mx-xp-table"><thead><tr><th scope="col">${esc(T('plugin.mixer.side_keyer','Keyer'))}</th>${th}</tr></thead><tbody>${rows}</tbody></table>`;
    }
    // ─── LIENS DE BUS ET TABLES DE SUBSTITUTION (0.23.77, décisions de Cyril du 28/11) ─────────────
    // Tout se règle ICI, au ⚙ (rubrique « Liens »), à chaud : les TABLES nommées (source → remplaçante,
    // et que faire d'une source absente : même source / ne bouge pas / noir), les LIENS (meneur →
    // suiveur, table, AUTO du meneur : coupe à la fin ou même transition, actif) et la TABLE DE CHAQUE
    // SORTIE. En exploitation, seulement la puce LIEN sur la rangée d'un bus suiveur (linkChipHtml).
    // Brouillons : une table s'édite en local (lkDrafts[id]) et part entière à « Enregistrer » ; un lien
    // part à chaque changement. Moteur sans liens (avant 0.23.77) : pas de rubrique.
    let lkTables=[], lkLinks=[], lkBuses=[], lkMissing=['same','hold','black'], lkAutos=['cut_at_end','same_transition'],
        lkSigLast='', lkDrafts={}, lkNew=null, lkEngine=false, lkMaxT=16, lkMaxL=32, lkRowsMax=64, lkNameMax=32;
    function linksFromState(s){
        lkEngine=Array.isArray(s&&s.links);
        lkTables=lkEngine&&Array.isArray(s.tables)?s.tables:[];
        lkLinks=lkEngine?s.links:[];
        const c=(s&&s.caps)||{};
        lkBuses=Array.isArray(c.buses)?c.buses:[];
        if(Array.isArray(c.table_missing)) lkMissing=c.table_missing;
        if(Array.isArray(c.link_auto)) lkAutos=c.link_auto;
        lkMaxT=c.max_tables||16; lkMaxL=c.max_links||32;
        lkSigLast=lkSig(s);
    }
    // The layer types are in it (0.23.81): a follower KEY greyed / noted follows a type changed elsewhere.
    function lkSig(s){ return JSON.stringify([s&&s.tables||null, s&&s.links||null, ((s&&s.outputs)||[]).map(o=>[o.id,o.table_id||null]),
        Array.from({length:nMes},(_,j)=>setMeKeyers(j+1).map(x=>x&&x.type)), setDsks().map(x=>x&&x.type)]); }
    // A KEY bus whose layer reads no key signal (0.23.81): the engine reads `key_input` for a LINEAR layer
    // only (script.py: _whole_layer_src, _me_lay_srcs, the slice plan) — DVE, luma, chroma, pattern and web
    // ignore it. Returns {name, type} of that layer, or null (a fill, a linear key, anything else).
    function lkKeyIdle(b){
        const k=/^me(\d+)\.k(\d+)\.key$/.exec(b||''), d=/^dsk(\d+)\.key$/.exec(b||'');
        const lay=k?setMeKeyers(parseInt(k[1],10))[parseInt(k[2],10)-1]:d?setDsks()[parseInt(d[1],10)-1]:null;
        if(!lay||!lay.type||lay.type==='linear') return null;
        return {name:k?((nMes>1?'M/E '+k[1]+' ':'')+'KEY '+k[2]):'DSK '+d[1], type:kTypeLabel(lay.type).replace(/\s*\(.*\)$/,'')};
    }
    // Libellé court d'un bus : « M/E 2 PGM », « K1 FILL » (M/E du pupitre seul), « DSK 1 KEY ».
    function busLabel(b){
        const m=/^me(\d)\.(pgm|pvw)$/.exec(b||''), k=/^me(\d)\.k(\d)\.(fill|key)$/.exec(b||''), d=/^dsk(\d)\.(fill|key)$/.exec(b||'');
        const me=n=>nMes>1?'M/E '+n+' ':'';
        if(m) return (me(m[1])+m[2].toUpperCase()).trim()||m[2].toUpperCase();
        if(k) return me(k[1])+'K'+k[2]+' '+k[3].toUpperCase();
        if(d) return 'DSK '+d[1]+' '+d[2].toUpperCase();
        return String(b||'—');
    }
    // Côté meneur de la puce : le M/E seul quand c'est le même bus d'un autre M/E (« LIEN ← M/E 1 »).
    function lkLeaderShort(L){
        const a=/^me(\d)\.(.+)$/.exec(L.leader||''), b=/^me(\d)\.(.+)$/.exec(L.follower||'');
        if(a&&b&&a[2]===b[2]&&a[1]!==b[1]) return 'M/E '+a[1];
        return busLabel(L.leader);
    }
    function lkSrcName(v){
        if(v==='black') return T('plugin.mixer.lk_black','NOIR');
        if(meOf(v)) return 'M/E '+meOf(v);
        const ins=(state&&state.inputs)||[];
        return Number.isInteger(v)?('#'+(v+1)+(ins[v]?' '+ins[v]:'')):'—';
    }
    function lkSrcOpts(sel,black){
        const n=busN(state), out=[];
        for(let i=0;i<n;i++) out.push([i,lkSrcName(i)]);
        for(let k=1;k<=nMes;k++) if(nMes>1) out.push(['me'+k,'M/E '+k]);
        if(black) out.push(['black',lkSrcName('black')]);
        return out.map(([v,l])=>`<option value="${esc(String(v))}"${String(v)===String(sel)?' selected':''}>${esc(l)}</option>`).join('');
    }
    function lkVal(v){ return /^-?\d+$/.test(String(v))?parseInt(v,10):String(v); }
    function lkMissLabel(m){ return T('plugin.mixer.lk_missing_'+m,{same:'même source',hold:'ne bouge pas',black:'noir'}[m]||m); }
    function lkAutoLabel(a){ return T('plugin.mixer.lk_auto_'+a,{cut_at_end:'coupe à la fin',same_transition:'même transition'}[a]||a); }
    function lkTableOpts(sel){
        return `<option value=""${sel==null?' selected':''}>${esc(T('plugin.mixer.lk_table_none','aucune (même source)'))}</option>`
            +lkTables.map(t=>`<option value="${t.id}"${t.id===sel?' selected':''}>${esc(t.name)}</option>`).join('');
    }
    // `follower` (0.23.81): a KEY that its layer ignores is greyed (disabled, reason in the label) — except
    // the one an existing link already follows, which stays selected and keeps working.
    function lkBusOpts(sel,follower){ return lkBuses.map(b=>{ const idle=follower?lkKeyIdle(b):null;
        return `<option value="${esc(b)}"${b===sel?' selected':''}${idle&&b!==sel?' disabled':''}>${esc(busLabel(b)+(idle?' — '+T('plugin.mixer.lk_key_idle_opt','sans effet en {t}').replace('{t}',idle.type):''))}</option>`; }).join(''); }
    function lkDraft(id){
        if(!lkDrafts[id]){
            const t=lkTables.find(x=>x.id===id);
            lkDrafts[id]=t?{name:t.name, missing:t.missing, rows:t.rows.map(r=>({src:r.src, dst:r.dst}))}:{name:'', missing:'same', rows:[]};
        }
        return lkDrafts[id];
    }
    function lkTableHtml(id){
        const d=lkDraft(id), isNew=id==='new', users=isNew?[]:lkLinks.filter(L=>L.table_id===id).map(L=>busLabel(L.follower))
            .concat((outs||[]).filter(o=>o.table_id===id).map(o=>o.name));
        const rows=d.rows.map((r,n)=>`<div class="mx-lk-row">
                <select class="ctl-select" onchange="__mx.lkRowSet('${id}',${n},'src',this.value)" aria-label="${esc(T('plugin.mixer.lk_src','Source'))}">${lkSrcOpts(r.src,false)}</select>
                <span class="meta" aria-hidden="true">→</span>
                <select class="ctl-select" onchange="__mx.lkRowSet('${id}',${n},'dst',this.value)" aria-label="${esc(T('plugin.mixer.lk_dst','Remplaçante'))}">${lkSrcOpts(r.dst,true)}</select>
                <button type="button" class="ctl-push ctl-push--small" onclick="__mx.lkRowDel('${id}',${n})" aria-label="${esc(T('plugin.mixer.lk_row_del','Retirer la ligne'))}">✕</button>
            </div>`).join('');
        return `<div class="mx-lk-table" data-lk-table="${id}">
            <div class="mx-lk-row">
                <input type="text" maxlength="${lkNameMax}" value="${esc(d.name)}" placeholder="${esc(T('plugin.mixer.lk_table_name','Nom de la table'))}"
                    oninput="__mx.lkTblField('${id}','name',this.value)" aria-label="${esc(T('plugin.mixer.lk_table_name','Nom de la table'))}">
                <label class="mx-k-field"><span class="ctl-knob-name">${esc(T('plugin.mixer.lk_missing','Source absente'))}</span>
                    <select class="ctl-select" onchange="__mx.lkTblField('${id}','missing',this.value)">${
                    lkMissing.map(m=>`<option value="${m}"${m===d.missing?' selected':''}>${esc(lkMissLabel(m))}</option>`).join('')}</select></label>
            </div>
            ${rows||`<p class="meta">${esc(T('plugin.mixer.lk_rows_none','Aucune ligne.'))}</p>`}
            ${users.length?`<p class="meta">${esc(T('plugin.mixer.lk_table_users','Utilisée par : {u}').replace('{u}',users.join(', ')))}</p>`:''}
            <div class="mx-out-actions">
                <button type="button" class="ctl-push ctl-push--small"${d.rows.length>=lkRowsMax?' disabled':''} onclick="__mx.lkRowAdd('${id}')">${esc(T('plugin.mixer.lk_row_add','Ajouter une ligne'))}</button>
                <button type="button" class="ctl-push ctl-push--small" onclick="__mx.lkTblSave('${id}')">${esc(T('plugin.mixer.lk_save','Enregistrer'))}</button>
                ${isNew?`<button type="button" class="ctl-push ctl-push--small" onclick="__mx.lkTblCancel('new')">${esc(T('plugin.mixer.out_cancel','Annuler'))}</button>`
                    :`<button type="button" class="ctl-push ctl-push--small ctl-push--danger" onclick="__mx.lkTblDel(${id})">${esc(T('plugin.mixer.lk_table_del','Supprimer la table'))}</button>`}
            </div></div>`;
    }
    function lkLinkHtml(L){
        const idle=lkKeyIdle(L.follower);
        const pp=/\.pgm$/.test(L.leader)&&/\.pgm$/.test(L.follower);
        return `<div class="mx-lk-row mx-lk-link" data-lk-link="${L.id}">
            <select class="ctl-select" onchange="__mx.lkLinkField(${L.id},'leader',this.value)" aria-label="${esc(T('plugin.mixer.lk_leader','Meneur'))}">${lkBusOpts(L.leader)}</select>
            <span class="meta" aria-hidden="true">→</span>
            <select class="ctl-select" onchange="__mx.lkLinkField(${L.id},'follower',this.value)" aria-label="${esc(T('plugin.mixer.lk_follower','Suiveur'))}">${lkBusOpts(L.follower,true)}</select>
            <select class="ctl-select" onchange="__mx.lkLinkField(${L.id},'table',this.value)" aria-label="${esc(T('plugin.mixer.lk_table','Table'))}">${lkTableOpts(L.table_id)}</select>
            ${pp?`<select class="ctl-select" onchange="__mx.lkLinkField(${L.id},'auto',this.value)" aria-label="${esc(T('plugin.mixer.lk_auto','AUTO du meneur'))}">${
                lkAutos.map(a=>`<option value="${a}"${a===L.auto?' selected':''}>${esc(lkAutoLabel(a))}</option>`).join('')}</select>`:''}
            <button type="button" role="switch" class="ctl-push ctl-push--led ctl-push--small" aria-pressed="${L.on?'true':'false'}" onclick="__mx.lkLinkToggle(${L.id})"
                aria-label="${esc(T('plugin.mixer.lk_on_aria','Lien {n} actif').replace('{n}',L.id))}"><span class="ctl-led"></span>${esc(T('plugin.mixer.lk_chip','LIEN'))}</button>
            <button type="button" class="ctl-push ctl-push--small" onclick="__mx.lkLinkDel(${L.id})" aria-label="${esc(T('plugin.mixer.lk_link_del','Retirer le lien'))}">✕</button>${
            idle?`<span class="meta mx-lk-note" data-lk-note="${L.id}">${esc(T('plugin.mixer.lk_key_idle','sans effet : {k} est en {t}').replace('{k}',idle.name).replace('{t}',idle.type))}</span>`:''}
        </div>`;
    }
    function sideLinksHtml(){
        if(!lkEngine) return '';
        const n=lkNew||(lkNew={leader:lkBuses[0]||'', follower:lkBuses[2]||lkBuses[1]||'', table:null, auto:'cut_at_end'});
        const pp=/\.pgm$/.test(n.leader)&&/\.pgm$/.test(n.follower);
        const tabs=lkTables.map(t=>lkTableHtml(t.id)).join('')+(lkDrafts.new?lkTableHtml('new'):'');
        const outRow=o=>`<label class="mx-k-field mx-lk-out"><span class="ctl-knob-name">${esc(o.name)}</span>
                <select class="ctl-select" onchange="__mx.lkOutTable(${o.id},this.value)" aria-label="${esc(T('plugin.mixer.lk_out_aria','Table de la sortie {o}').replace('{o}',o.name))}">${lkTableOpts(o.table_id||null)
                    .replace(esc(T('plugin.mixer.lk_table_none','aucune (même source)')),esc(T('plugin.mixer.lk_out_none','aucune')))}</select></label>`;
        // Several M/E (0.23.81): the outputs grouped under the M/E that feeds them (o.me), in M/E order;
        // one M/E: the flat list, as before.
        const outRows=nMes>1
            ? Array.from({length:nMes},(_,j)=>j+1).map(k=>{ const os=(outs||[]).filter(o=>(o.me||1)===k); return os.length
                ? `<div class="mx-lk-outs-me" role="group" aria-label="M/E ${k}" data-lk-me="${k}"><span class="mx-lk-outs-me-lab">M/E ${k}</span>${os.map(outRow).join('')}</div>` : ''; }).join('')
            : (outs||[]).map(outRow).join('');
        return `<span class="mx-preset-section-label">${esc(T('plugin.mixer.lk_tables','Tables'))}</span>
            <p class="meta">${esc(T('plugin.mixer.lk_tables_help','Une ligne = une source et sa remplaçante. Une table sert aux liens et aux sorties.'))}</p>
            ${tabs||`<p class="meta">${esc(T('plugin.mixer.lk_tables_none','Aucune table.'))}</p>`}
            <div class="mx-out-actions"><button type="button" class="ctl-push ctl-push--small"${lkTables.length>=lkMaxT||lkDrafts.new?' disabled':''} onclick="__mx.lkTblNew()">${esc(T('plugin.mixer.lk_table_new','Nouvelle table'))}</button></div>
            <span class="mx-preset-section-label">${esc(T('plugin.mixer.lk_links','Liens'))}</span>
            <p class="meta">${esc(T('plugin.mixer.lk_links_help','Le suiveur prend, sur la même image, ce que la table donne pour la source du meneur. Un choix à la main tient jusqu\'au prochain changement du meneur.'))}</p>
            ${lkLinks.map(lkLinkHtml).join('')||`<p class="meta">${esc(T('plugin.mixer.lk_links_none','Aucun lien.'))}</p>`}
            <div class="mx-lk-row mx-lk-new">
                <select class="ctl-select" onchange="__mx.lkNewField('leader',this.value)" aria-label="${esc(T('plugin.mixer.lk_leader','Meneur'))}">${lkBusOpts(n.leader)}</select>
                <span class="meta" aria-hidden="true">→</span>
                <select class="ctl-select" onchange="__mx.lkNewField('follower',this.value)" aria-label="${esc(T('plugin.mixer.lk_follower','Suiveur'))}">${lkBusOpts(n.follower,true)}</select>
                <select class="ctl-select" onchange="__mx.lkNewField('table',this.value)" aria-label="${esc(T('plugin.mixer.lk_table','Table'))}">${lkTableOpts(n.table)}</select>
                ${pp?`<select class="ctl-select" onchange="__mx.lkNewField('auto',this.value)" aria-label="${esc(T('plugin.mixer.lk_auto','AUTO du meneur'))}">${
                    lkAutos.map(a=>`<option value="${a}"${a===n.auto?' selected':''}>${esc(lkAutoLabel(a))}</option>`).join('')}</select>`:''}
                <button type="button" class="ctl-push ctl-push--small"${lkLinks.length>=lkMaxL?' disabled':''} onclick="__mx.lkLinkAdd()">${esc(T('plugin.mixer.lk_link_add','Ajouter le lien'))}</button>
            </div>
            <span class="mx-preset-section-label">${esc(T('plugin.mixer.lk_outputs','Table de chaque sortie'))}</span>
            <p class="meta">${esc(T('plugin.mixer.lk_outputs_help','Dans l\'image de la sortie, tout ce que la table liste est remplacé : fond, keyers, DSK, et dans les M/E ré-entrés. Le pupitre ne bouge pas.'))}</p>
            <div class="mx-lk-outs">${outRows}</div>`;
    }
    function linksRender(){ const el=$('#mx-side-links'); if(el) el.innerHTML=sideLinksHtml(); }
    function lkErr(j,status){
        const p=(j&&j.params)||{};
        if(j&&j.code==='link_cycle') return T('plugin.mixer.err_link_cycle','Refusé : ce lien fermerait une boucle ({cycle}).').replace('{cycle}',p.cycle||'?');
        if(j&&j.code==='link_self') return T('plugin.mixer.err_link_self','Un bus ne peut pas se suivre lui-même.');
        if(j&&j.code==='link_follower_taken') return T('plugin.mixer.err_link_follower_taken','Ce bus suit déjà un autre meneur (lien {n}).').replace('{n}',p.link!=null?p.link:'?');
        if(j&&j.code==='table_in_use') return T('plugin.mixer.err_table_in_use','Table utilisée ({u}) : retirez-la d\'abord des liens et des sorties.').replace('{u}',p.users||'?');
        if(j&&j.code==='table_name_taken') return T('plugin.mixer.err_table_name_taken','Le nom « {n} » est déjà pris.').replace('{n}',p.name||'?');
        if(j&&j.code==='table_unknown') return T('plugin.mixer.err_table_unknown','Table inconnue : {t}.').replace('{t}',p.table||'?');
        if(j&&(j.code==='table_full'||j.code==='link_full')) return T('plugin.mixer.err_lk_full','{max} au plus sur ce mélangeur.').replace('{max}',p.max!=null?p.max:'?');
        if(j&&Array.isArray(j.rejected)) return T('plugin.mixer.err_lk_rejected','Valeur refusée : {f}.').replace('{f}',j.rejected.join(', '));
        return engineErr(j,status);
    }
    async function lkPost(path,body){
        if(VMID==null) return null;
        try{
            const r=await fetch(`/api/containers/${VMID}/plugin/${path}`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body||{})});
            let j={}; try { j=await r.json(); } catch (_) {}
            if(!r.ok) throw new Error(lkErr(j,r.status));
            clearError(); return j;
        }catch(e){ showError(T('plugin.mixer.lk_err','Liens : ')+e.message); return null; }
        finally{ fetchState({fullRebuild:false}); }
    }
    function lkTblNew(){ lkDrafts.new={name:'', missing:'same', rows:[]}; linksRender(); }
    function lkTblCancel(id){ delete lkDrafts[id]; linksRender(); }
    function lkTblField(id,f,v){ id=id==='new'?id:parseInt(id,10); lkDraft(id)[f]=v; }
    function lkRowAdd(id){ id=id==='new'?id:parseInt(id,10); const d=lkDraft(id); d.rows.push({src:0, dst:0}); linksRender(); }
    function lkRowSet(id,n,f,v){ id=id==='new'?id:parseInt(id,10); const r=lkDraft(id).rows[n]; if(r) r[f]=lkVal(v); }
    function lkRowDel(id,n){ id=id==='new'?id:parseInt(id,10); lkDraft(id).rows.splice(n,1); linksRender(); }
    async function lkTblSave(id){
        id=id==='new'?id:parseInt(id,10);
        const d=lkDraft(id), body={name:String(d.name||'').trim(), missing:d.missing, rows:d.rows.map(r=>({src:r.src, dst:r.dst}))};
        if(!body.name){ showError(T('plugin.mixer.lk_name_required','Une table doit avoir un nom.')); return; }
        if(id!=='new') body.table=id;
        const j=await lkPost('tables',body);
        if(j){ delete lkDrafts[id]; if(Array.isArray(j.tables)) lkTables=j.tables; linksRender(); }
    }
    async function lkTblDel(id){ const j=await lkPost('tables',{remove:id}); if(j){ delete lkDrafts[id]; if(Array.isArray(j.tables)) lkTables=j.tables; linksRender(); } }
    async function lkLinkField(id,f,v){
        const body={link:id}; body[f]=f==='table'?(v===''?null:parseInt(v,10)):v;
        const j=await lkPost('links',body); if(!j) linksRender();
    }
    function lkLinkToggle(id){ const L=lkLinks.find(x=>x.id===id); return lkPost('links',{link:id, on:!(L&&L.on)}); }
    function lkLinkDel(id){ return lkPost('links',{remove:id}); }
    function lkNewField(f,v){ if(!lkNew) return; lkNew[f]=f==='table'?(v===''?null:parseInt(v,10)):v; if(f!=='table'&&f!=='auto') linksRender(); }
    async function lkLinkAdd(){
        const n=lkNew||{}; const body={leader:n.leader, follower:n.follower, table:n.table, on:true};
        if(/\.pgm$/.test(n.leader)&&/\.pgm$/.test(n.follower)) body.auto=n.auto||'cut_at_end';
        const j=await lkPost('links',body); if(j){ lkNew=null; if(Array.isArray(j.links)) lkLinks=j.links; linksRender(); }
    }
    function lkOutTable(oid,v){ return lkPost('outputs',{output:oid, table:v===''?null:parseInt(v,10)}); }
    // PUCE « LIEN ← M/E 1 » sur la rangée d'un bus SUIVEUR : un appui coupe ou rétablit le lien.
    function linkChipHtml(busId){
        const L=lkLinks.find(x=>x.follower===busId); if(!L) return '';
        const lab=T('plugin.mixer.lk_chip_lab','LIEN ← {l}').replace('{l}',lkLeaderShort(L));
        const tip=(L.on?T('plugin.mixer.lk_chip_on','Suit {l}{t} — toucher pour couper le lien'):T('plugin.mixer.lk_chip_off','Lien coupé avec {l} — toucher pour le rétablir'))
            .replace('{l}',busLabel(L.leader)).replace('{t}',L.table?' ('+L.table+')':'');
        return `<button type="button" role="switch" class="ctl-push ctl-push--led ctl-push--small mx-link-chip" data-link="${L.id}" aria-pressed="${L.on?'true':'false'}"
            title="${esc(tip)}" aria-label="${esc(tip)}" onclick="__mx.lkLinkToggle(${L.id})"><span class="ctl-led"></span>${esc(lab)}</button>`;
    }
    function linkSlotHtml(busId){ return busId?`<span class="mx-link-slot" data-link-bus="${esc(busId)}">${linkChipHtml(busId)}</span>`:''; }
    function linkChipsRender(){
        $all('[data-link-bus]').forEach(el=>{ const h=linkChipHtml(el.dataset.linkBus); if(el._mxLk!==h){ el.innerHTML=h; el._mxLk=h; } });
    }
    // ─── Sorties programme (0.23.53) ──────────────────────────────────────────────────────────
    // Moteur à sorties (`s.outputs`) : MATRICE couches × sorties (une colonne par sortie, son nom),
    // une ligne « Tally » (la sortie compte-t-elle pour le tally), la base du PVW — tout à chaud par
    // POST /outputs (persisté). Puis la FORME (ajouter, renommer, retirer une sortie ; PVW oui/non) :
    // un brouillon, appliqué par redéploiement (↻) après une confirmation qui liste les abonnés qui
    // seront débranchés (GET /api/containers/<vmid>/flow_consumers). Moteur plus ancien : la matrice
    // d'avant (PGM fixe, CLEAN par le booléen des keyers).
    let outs=null, pvwBase=null, pvwShm=null, outMax=4, outMaxMe=4, outNameMax=24, lastOutputs='', outDraft=null;
    function outputsFromState(s){
        outs=Array.isArray(s.outputs)?s.outputs.map(o=>({id:o.id, name:o.name, shm:o.shm, tally:!!o.tally, layers:(o.layers||[]).slice(), me:o.me||1, table_id:o.table_id||null})):null;
        pvwBase=(s.pvw_base===undefined)?0:s.pvw_base; pvwShm=s.pvw_shm||null;
        outMax=(s.caps&&s.caps.max_outputs)||4; outNameMax=(s.caps&&s.caps.output_name_max)||24;
        outMaxMe=(s.caps&&s.caps.max_outputs_per_me)||outMax;         // 0.23.83: 4 outputs PER M/E
        lastOutputs=JSON.stringify([s.outputs||null, s.pvw_base===undefined?0:s.pvw_base]);
    }
    function layerKey(i){ return i<keyers.length?`k${i+1}`:`d${i-keyers.length+1}`; }
    function outCellHtml(o,i){
        const key=layerKey(i), on=o.layers.includes(key);
        return `<td><button type="button" role="switch" class="ctl-push ctl-push--led ctl-push--small mx-xp" data-out="${o.id}" data-layer="${key}"
            aria-pressed="${on?'true':'false'}" aria-label="${esc(kName(i)+' → '+o.name)}" onclick="__mx.outLayer(${o.id},'${key}')"
            title="${esc(T('plugin.mixer.out_toggle','{k} sur la sortie {o}').replace('{k}',kName(i)).replace('{o}',o.name))}"><span class="ctl-led"></span></button></td>`;
    }
    function outRowHtml(i,k){
        return `<tr><th scope="row"><span class="mx-xp-k">${esc(kName(i))}</span><span class="mx-xp-sub" data-xp-sub="${i}">${esc(xpSub(k))}</span></th>${
            outs.map(o=>outCellHtml(o,i)).join('')}</tr>`;
    }
    // Plusieurs M/E (0.23.76) : la matrice montre les sorties du M/E du pupitre, ses keyers, et les DSK
    // pour le M/E 1 seulement (le moteur refuse un DSK ailleurs : dsk_me1_only).
    function outsShown(){ return nMes>1?(outs||[]).filter(o=>(o.me||1)===meCur):(outs||[]); }
    function outputsMatrixHtml(){
        const all=outs; outs=outsShown();
        try { return outputsMatrixBody(); } finally { outs=all; }
    }
    function outputsMatrixBody(){
        if(!outs.length) return `<span class="mx-preset-section-label">${esc(T('plugin.mixer.out_title','Sorties des keyers'))}</span>
            <p class="meta">${esc((outPart()?T('plugin.mixer.me_no_output_tab','Aucune sortie ne prend le M/E {k} : son programme n\'est publié que si une sortie le prend (Sorties › Liste ↻).')
                :T('plugin.mixer.me_no_output','Aucune sortie ne prend le M/E {k} : son programme n\'est publié que si une sortie le prend (forme des sorties, plus bas).')).replace('{k}',meCur))}</p>`;
        const th=outs.map(o=>`<th scope="col" title="${esc(o.shm)}">${esc(o.name)}</th>`).join('');
        const rows=keyers.map((k,i)=>outRowHtml(i,k)).join('')+(nMes>1&&meCur!==1?'':dsks.map((k,j)=>outRowHtml(keyers.length+j,k)).join(''));
        const tally=`<tr class="mx-out-tally"><th scope="row"><span class="mx-xp-k">${esc(T('plugin.mixer.out_tally','Tally'))}</span><span class="mx-xp-sub">${esc(T('plugin.mixer.out_tally_sub','compte pour le tally'))}</span></th>${
            outs.map(o=>`<td><button type="button" role="switch" class="ctl-push ctl-push--led ctl-push--small mx-xp" style="--ctl-tone:var(--status-stopped-fg)"
                data-out-tally="${o.id}" aria-pressed="${o.tally?'true':'false'}" onclick="__mx.outTally(${o.id})"
                aria-label="${esc(T('plugin.mixer.out_tally_of','{o} compte pour le tally').replace('{o}',o.name))}"><span class="ctl-led"></span></button></td>`).join('')}</tr>`;
        const pvw=((nMes>1&&meCur!==1)||outPart())?'':outputsPvwHtml(false);
        return `<span class="mx-preset-section-label">${esc(T('plugin.mixer.out_title','Sorties des keyers'))}</span>
            <p class="meta">${esc(T('plugin.mixer.out_help_multi','Fond, transition et état des couches sont communs ; chaque sortie choisit ses couches.'))}</p>
            <table class="mx-xp-table"><thead><tr><th scope="col">${esc(T('plugin.mixer.out_layer','Couche'))}</th>${th}</tr></thead><tbody>${rows}${tally}</tbody></table>
            ${pvw}`;
    }
    // « PVW basé sur »: an output of M/E 1 (the engine takes the PVW from M/E 1 only). `all` (tab list
    // page, whatever M/E the desk aims at): every M/E 1 output, in a block of its own.
    function outputsPvwHtml(all){
        const os=all?(outs||[]).filter(o=>(o.me||1)===1):outs;
        const h=pvwBase==null
            ? `<p class="meta">${esc(T('plugin.mixer.out_pvw_none','Pas de sortie PVW.'))}</p>`
            : `<label class="mx-k-field"><span class="ctl-knob-name">${esc(T('plugin.mixer.out_pvw_base','PVW basé sur'))}</span>
                <select class="ctl-select" id="mx-out-pvw" onchange="__mx.outPvwBase(this.value)" aria-label="${esc(T('plugin.mixer.out_pvw_base','PVW basé sur'))}">${
                os.map(o=>`<option value="${o.id}"${o.id===pvwBase?' selected':''}>${esc(o.name)}</option>`).join('')}</select></label>`;
        return all?`<div class="mx-set-pvw">${h}</div>`:h;
    }
    // FORME (↻) : brouillon local, appliqué par redéploiement.
    function outDraftReset(){ outDraft={list:outs.map(o=>({id:o.id, name:o.name, tally:o.tally, layers:o.layers.slice(), me:o.me||1})), pvw:pvwBase!=null, pvwBase:pvwBase,
        // 0.23.83 : les Aux (nom, source de départ, couleur de tally) et le programme publié des M/E 2..n
        aux:auxList(state).map(a=>({id:a.id, name:a.name, source:a.source, tally:a.tally||'none'})),
        pub:Array.from({length:Math.max(0,nMes-1)},(_,j)=>{ const d=meDoc(j+2)||{}; return {me:j+2, on:!!d.published, tally:d.publish_tally||'none'}; })}; }
    // Name of a new PROGRAM output (0.23.83: never « AUX n », an Aux is another thing): « PGM » + the M/E
    // (« PGM 2 » on M/E 2), then « … B », « … C » when taken.
    function progName(used,me){
        const base='PGM'+(me>1?' '+me:''), u=used.map(x=>String(x).trim().toUpperCase());
        if(!u.includes(base)) return base;
        for(const c of 'BCDEFGHIJ'){ const nm=base+(me>1?'':' ')+c; if(!u.includes(nm.toUpperCase())) return nm; }
        return base+' X';
    }
    const AUX_MAX=8, AUX_COLS=[['none','plugin.mixer.aux_tally_none','aucun'],['red','plugin.mixer.tally_red','Rouge'],['green','plugin.mixer.tally_green','Vert']];
    function auxColHtml(cur,act){
        return AUX_COLS.map(([v,k,fb])=>`<button type="button" class="ctl-push ctl-push--led ctl-push--small" role="radio" aria-checked="${cur===v?'true':'false'}" aria-pressed="${cur===v?'true':'false'}"${
            v==='red'?' style="--ctl-tone:var(--bus-pgm)"':v==='green'?' style="--ctl-tone:var(--bus-pvw)"':''} onclick="${act(v)}"><span class="ctl-led"></span>${esc(T(k,fb))}</button>`).join('');
    }
    function auxSrcOpts(cur){
        return auxItems(state||{}).map(it=>{ const v=String(it.v), lab=it.kind==='input'?'#'+(it.v+1)+((state.inputs||[])[it.v]?' '+state.inputs[it.v]:'')
            :it.kind==='me'?'M/E '+it.me:it.kind==='output'?it.name:T('plugin.mixer.src_black','Noir');
            return `<option value="${esc(v)}"${String(cur)===v?' selected':''}>${esc(lab)}</option>`; }).join('');
    }
    function auxSet(i,f,v){ const a=outDraft&&outDraft.aux[i]; if(!a) return; a[f]=(f==='source'&&/^\d+$/.test(String(v)))?parseInt(v,10):v; if(f!=='name') outputsRender(); }
    function auxAdd(){ if(!outDraft) outDraftReset(); if(outDraft.aux.length>=AUX_MAX) return;
        outDraft.aux.push({id:null, name:'', source:0, tally:'none'}); outputsRender(); }
    function auxRemove(i){ if(outDraft&&outDraft.aux[i]){ outDraft.aux.splice(i,1); outputsRender(); } }
    function pubSet(k,f,v){ const p=outDraft&&outDraft.pub.find(x=>x.me===k); if(!p) return; p[f]=f==='on'?!p.on:v; outputsRender(); }
    // M/E d'une sortie (forme, ↻) : la changer vide ses couches (celles de l'autre M/E n'y existent pas).
    const outDraftOf=k=>outDraft.list.filter(o=>(o.me||1)===k).length;
    // The M/E a new output goes to: the one the desk aims at, else the first with room (0.23.83: 4 per M/E).
    function outAddMe(){ const pref=nMes>1?meCur:1; if(outDraftOf(pref)<outMaxMe) return pref;
        for(let k=1;k<=nMes;k++) if(outDraftOf(k)<outMaxMe) return k; return 0; }
    function outMe(n,v){ const o=outDraft&&outDraft.list[n], k=parseInt(v,10); if(!o||o.id===0||!(k>=1&&k<=nMes)||k===o.me||outDraftOf(k)>=outMaxMe) return; o.me=k; o.layers=[]; outputsRender(); }
    function outputsShapeHtml(){
        if(!outDraft) outDraftReset();
        const rows=outDraft.list.map((o,n)=>`<div class="mx-out-row">
                <input type="text" maxlength="${outNameMax}" value="${esc(o.name)}" data-out-name="${n}" oninput="__mx.outName(${n},this.value)"
                    aria-label="${esc(T('plugin.mixer.out_name','Nom de la sortie'))}">
                <span class="meta mx-out-id">${o.id==null?esc(T('plugin.mixer.out_new','nouvelle')):esc(T('plugin.mixer.out_slot','slot {n}').replace('{n}',o.id))}</span>${nMes>1?(o.id===0?`<span class="meta">M/E 1</span>`:`<select class="ctl-select mx-out-me" onchange="__mx.outMe(${n},this.value)" aria-label="${esc(T('plugin.mixer.out_me','M/E de la sortie'))}">${
                    Array.from({length:nMes},(_,j)=>`<option value="${j+1}"${(o.me||1)===j+1?' selected':''}>M/E ${j+1}</option>`).join('')}</select>`):''}
                ${o.id===0?`<span class="meta">${esc(T('plugin.mixer.out_pgm_always','toujours là'))}</span>`
                    :`<button type="button" class="ctl-push ctl-push--small" onclick="__mx.outRemove(${n})">${esc(T('plugin.mixer.out_remove','Retirer'))}</button>`}
            </div>`).join('');
        const full=!outAddMe();
        const auxRows=outDraft.aux.map((a,i)=>`<div class="mx-out-row" data-aux-row="${i}">
                <span class="ctl-bus-lab ctl-bus-lab--tag" data-bus="aux">${a.id!=null?'AUX '+a.id:esc(T('plugin.mixer.out_new','nouvelle'))}</span>
                <input type="text" maxlength="${outNameMax}" value="${esc(a.name)}" placeholder="${esc(a.id!=null?'AUX '+a.id:'AUX')}" oninput="__mx.auxSet(${i},'name',this.value)"
                    aria-label="${esc(T('plugin.mixer.aux_name','Nom de l\'Aux'))}">
                <label class="mx-k-field"><span class="ctl-knob-name">${esc(T('plugin.mixer.aux_start','Source au démarrage'))}</span>
                    <select class="ctl-select" onchange="__mx.auxSet(${i},'source',this.value)">${auxSrcOpts(a.source)}</select></label>
                <span class="mx-out-tallycol" role="radiogroup" aria-label="${esc(T('plugin.mixer.aux_tally','Tally'))}">${auxColHtml(a.tally,v=>`__mx.auxSet(${i},'tally','${v}')`)}</span>
                <button type="button" class="ctl-push ctl-push--small" onclick="__mx.auxRemove(${i})">${esc(T('plugin.mixer.out_remove','Retirer'))}</button>
            </div>`).join('');
        const pubRows=outDraft.pub.map(p=>`<div class="mx-out-row" data-pub-row="${p.me}">
                <button type="button" role="switch" class="ctl-push ctl-push--led ctl-push--small" aria-pressed="${p.on?'true':'false'}" onclick="__mx.pubSet(${p.me},'on')"><span class="ctl-led"></span>${
                    esc(T('plugin.mixer.pub_me','Publier le programme du M/E {k}').replace('{k}',p.me))}</button>
                <span class="meta">${esc(p.on?(setupHost?setupHost+'_me'+p.me:'_me'+p.me):T('plugin.mixer.pub_off','non publié'))}</span>
                ${p.on?`<span class="mx-out-tallycol" role="radiogroup" aria-label="Tally">${auxColHtml(p.tally,v=>`__mx.pubSet(${p.me},'tally','${v}')`)}</span>`:''}
            </div>`).join('');
        return `<span class="mx-preset-section-label">${esc(T('plugin.mixer.out_shape','Sorties (↻ redéploiement)'))}</span>
            <p class="meta">${esc(T('plugin.mixer.out_shape_help','Ajouter, renommer ou retirer une sortie, ou le PVW, redémarre le mélangeur : l\'antenne est coupée quelques secondes. Le nom donne le flux : <machine>_<nom>.'))}</p>
            <div class="mx-out-rows">${rows}</div>
            <div class="mx-out-actions">
                <button type="button" class="ctl-push ctl-push--small"${full?' disabled':''} onclick="__mx.outAdd()">${esc(T('plugin.mixer.out_add','Ajouter une sortie'))}</button>
                <button type="button" role="switch" class="ctl-push ctl-push--led ctl-push--small" aria-pressed="${outDraft.pvw?'true':'false'}" onclick="__mx.outPvwToggle()"><span class="ctl-led"></span>${esc(T('plugin.mixer.out_pvw','Sortie PVW'))}</button>${
                // the side panel keeps the outputs alone (0.23.82 to the byte); Liste ↻ (tab) also manages the Auxes and the M/E programs
                outPart()==='list'?'':`
                <button type="button" class="ctl-push ctl-push--small" onclick="__mx.outApply()">${esc(T('plugin.mixer.out_apply','Appliquer ↻'))}</button>
                <button type="button" class="ctl-push ctl-push--small" onclick="__mx.outCancel()">${esc(T('plugin.mixer.out_cancel','Annuler'))}</button>
            </div>`}${outPart()!=='list'?'':`
            </div>
            <span class="mx-preset-section-label">${esc(T('plugin.mixer.aux_title','Aux · source choisie en exploitation'))}</span>
            <p class="meta">${esc(T('plugin.mixer.aux_help','Un Aux publie la source qu\'on lui donne au pupitre : une entrée, le programme d\'un M/E, une sortie programme ou du noir. Flux <machine>_aux<n>. Ajouter ou retirer un Aux redémarre le mélangeur.'))}</p>
            <div class="mx-out-rows">${auxRows}</div>
            <div class="mx-out-actions"><button type="button" class="ctl-push ctl-push--small"${outDraft.aux.length>=AUX_MAX?' disabled':''} onclick="__mx.auxAdd()">${
                esc(T('plugin.mixer.aux_add','＋ Aux ({n}/{max})').replace('{n}',outDraft.aux.length).replace('{max}',AUX_MAX))}</button></div>
            ${pubRows?`<span class="mx-preset-section-label">${esc(T('plugin.mixer.pub_title','Programmes des M/E'))}</span>
            <p class="meta">${esc(T('plugin.mixer.pub_help','Le programme d\'un M/E (son fond et tous ses keyers, ce qu\'il donne en ré-entrée) peut être publié tel quel, sans sortie programme. Redémarre le mélangeur.'))}</p>
            <div class="mx-out-rows">${pubRows}</div>`:''}
            <div class="mx-out-actions">
                <button type="button" class="ctl-push ctl-push--small" onclick="__mx.outApply()">${esc(T('plugin.mixer.out_apply','Appliquer ↻'))}</button>
                <button type="button" class="ctl-push ctl-push--small" onclick="__mx.outCancel()">${esc(T('plugin.mixer.out_cancel','Annuler'))}</button>
            </div>`}`;
    }
    function outputsRender(){
        const el=$('#mx-side-outputs'); if(!el) return;
        el.innerHTML=sideOutputsHtml(null);
    }
    async function outPost(body){
        if(VMID==null) return false;
        try{
            const r=await fetch(`/api/containers/${VMID}/plugin/outputs`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
            const d=await r.json().catch(()=>({}));
            if(!r.ok) throw new Error(d.error||('HTTP '+r.status));
            if(Array.isArray(d.outputs)){ outs=d.outputs; if('pvw_base' in d) pvwBase=d.pvw_base; outputsRender(); }
            clearError(); return true;
        }catch(e){ showError(T('plugin.mixer.out_err','Sorties : ')+e.message); outputsRender(); return false; }
    }
    function outLayer(id,key){
        const o=(outs||[]).find(x=>x.id===id); if(!o) return;
        const on=!o.layers.includes(key);
        o.layers=on?o.layers.concat([key]):o.layers.filter(x=>x!==key);
        outputsRender();
        outPost({output:id, layer:key, on});
    }
    function outTally(id){
        const o=(outs||[]).find(x=>x.id===id); if(!o) return;
        o.tally=!o.tally; outputsRender(); outPost({output:id, tally:o.tally});
    }
    function outPvwBase(v){ const id=parseInt(v,10); if(!Number.isInteger(id)) return; pvwBase=id; outPost({pvw_base:id}); }
    function outName(n,v){ if(outDraft&&outDraft.list[n]) outDraft.list[n].name=v; }
    function outAdd(){
        if(!outDraft) outDraftReset();
        const me=outAddMe(); if(!me) return;
        // Nouvelle sortie : aucune couche (une couche s'ajoute à la seule sortie de base du PVW).
        // Nom par défaut : le premier « AUX n » libre (un nom en double donnerait le même flux).
        outDraft.list.push({id:null, name:progName(outDraft.list.map(o=>o.name),me), tally:false, layers:[], me});
        outputsRender();
    }
    function outRemove(n){ if(outDraft&&outDraft.list[n]&&outDraft.list[n].id!==0){ outDraft.list.splice(n,1); outputsRender(); } }
    function outPvwToggle(){ if(!outDraft) outDraftReset(); outDraft.pvw=!outDraft.pvw; outputsRender(); }
    function outCancel(){ outDraft=null; outputsRender(); }
    // Suffixe du flux d'une sortie : MÊME règle que hooks.py:output_slug (le serveur fait foi ; ceci ne
    // sert qu'à ne pas annoncer comme perdu le flux d'une sortie dont seul le libellé change, 0.23.55).
    function outSlug(name,id){
        let s=String(name||'').normalize('NFKD').replace(/[^\x00-\x7f]/g,'').toLowerCase().replace(/[^a-z0-9_]/g,'_');
        while(s.includes('__')) s=s.replace(/__/g,'_');
        s=s.replace(/^_+|_+$/g,'').slice(0,outNameMax).replace(/^_+|_+$/g,'');
        return s||('out'+id);
    }
    // Flux qui disparaissent avec ce brouillon : sorties retirées ou renommées (autre flux), PVW retiré.
    function outLost(){
        const keep=new Map(outDraft.list.filter(o=>o.id!=null).map(o=>[o.id,o.name.trim()]));
        const lost=outs.filter(o=>!keep.has(o.id)||(keep.get(o.id)!==o.name&&outSlug(keep.get(o.id),o.id)!==outSlug(o.name,o.id))).map(o=>o.shm);
        if(pvwBase!=null&&!outDraft.pvw&&pvwShm) lost.push(pvwShm);
        const keepAux=new Set(outDraft.aux.filter(a=>a.id!=null).map(a=>a.id));
        auxList(state).forEach(a=>{ if(!keepAux.has(a.id)) lost.push(a.shm); });
        outDraft.pub.forEach(p=>{ const d=meDoc(p.me)||{}; if(d.published&&!p.on&&d.published_shm) lost.push(d.published_shm); });
        return lost;
    }
    // Auxes and M/E programs in the request only when there are some / they change (otherwise the body of 0.23.82).
    function outShapeExtra(){
        const x={};
        if(outDraft.aux.length||auxList(state).length)
            x.auxes=outDraft.aux.map(a=>Object.assign({name:String(a.name||'').trim(), source:a.source, tally:a.tally}, a.id!=null?{id:a.id}:{}));
        if(outDraft.pub.some(p=>{ const d=meDoc(p.me)||{}; return !!d.published!==!!p.on||(d.publish_tally||'none')!==p.tally; }))
            x.me_publish=outDraft.pub.map(p=>({me:p.me, on:!!p.on, tally:p.tally}));
        return x;
    }
    async function outApply(){
        if(VMID==null||!outDraft) return;
        const list=outDraft.list.map(o=>Object.assign({name:o.name.trim(), tally:o.tally, layers:o.layers}, o.id!=null?{id:o.id}:{}, nMes>1?{me:o.me||1}:{}));
        if(list.some(o=>!o.name)){ showError(T('plugin.mixer.out_name_required','Chaque sortie doit avoir un nom.')); return; }
        let pb=null;
        if(outDraft.pvw) pb=(pvwBase!=null&&list.some(o=>o.id===pvwBase))?pvwBase:0;
        // 0.23.55 : le serveur d'abord, SANS confirmation — forme inchangée (libellé seul, couches,
        // tally) → appliqué à chaud, rien n'est coupé ; sinon il répond confirm_required et l'on
        // demande la confirmation ↻ comme avant.
        try{
            const r0=await fetch(`/api/containers/${VMID}/control/outputs`,{method:'POST',headers:{'Content-Type':'application/json'},
                body:JSON.stringify(Object.assign({outputs:list, pvw_base:pb}, outShapeExtra()))});
            const d0=await r0.json().catch(()=>({}));
            if(r0.ok){
                outDraft=null; clearError();
                TOAST(T('plugin.mixer.out_applied_hot','Sorties mises à jour, sans coupure.'),'info');
                fetchState({fullRebuild:false}); return;
            }
            if(d0.error!=='confirm_required') throw new Error(d0.error||('HTTP '+r0.status));
        }catch(e){ showError(T('plugin.mixer.out_err','Sorties : ')+e.message); return; }
        const lost=outLost();
        let who=[];
        try{
            const r=await fetch(`/api/containers/${VMID}/flow_consumers`,{cache:'no-store'});
            const d=await r.json();
            const by=new Map((d.outputs||[]).map(o=>[o.shm,o.consumers||[]]));
            lost.forEach(shm=>(by.get(shm)||[]).forEach(c=>who.push(`${shm} → #${c.vmid} ${c.hostname}`)));
        }catch(e){ showError(T('plugin.mixer.out_consumers_err','Abonnés introuvables : ')+e.message); return; }
        const msg=T('plugin.mixer.out_confirm_msg','Le mélangeur va redémarrer : l\'antenne sera coupée quelques secondes.')
            +(lost.length?'\n\n'+T('plugin.mixer.out_confirm_lost','Flux qui disparaissent : {l}').replace('{l}',lost.join(', ')):'')
            +(who.length?'\n\n'+T('plugin.mixer.out_confirm_who','Seront débranchés : {w}').replace('{w}',who.join(' ; '))
                        :(lost.length?'\n\n'+T('plugin.mixer.out_confirm_nobody','Personne ne les lit.'):''));
        const ok=window.mxlConfirm?await window.mxlConfirm({title:T('plugin.mixer.out_confirm_title','Changer les sorties'), message:msg,
                confirmLabel:T('plugin.mixer.out_apply','Appliquer ↻'), cancelLabel:T('plugin.mixer.out_cancel','Annuler')})
            :window.confirm(msg);
        if(!ok) return;
        try{
            const r=await fetch(`/api/containers/${VMID}/control/outputs`,{method:'POST',headers:{'Content-Type':'application/json'},
                body:JSON.stringify(Object.assign({outputs:list, pvw_base:pb, confirm:true}, outShapeExtra()))});
            const d=await r.json().catch(()=>({}));
            if(!r.ok) throw new Error(d.error||('HTTP '+r.status));
            outDraft=null; clearError();
            TOAST(T('plugin.mixer.out_applied','Sorties enregistrées — redémarrage du mélangeur.'),'info');
        }catch(e){ showError(T('plugin.mixer.out_err','Sorties : ')+e.message); }
    }
    // Éditeur d'une couche du panneau : `dsk` faux = les keyers (sélecteur parmi eux), vrai = les DSK
    // (0.23.52, rubrique DSK). Mêmes réglages ; un DSK n'a ni CLEAN ni sauvegardes de keyer.
    function sideKeyerHtml(s,dsk){
        const list=dsk?dsks:keyers, off=dsk?keyers.length:0;
        if(!list.length) return '';
        const sel=dsk?sideDsk:sideKeyer;
        const i=off+Math.min(sel,list.length-1), k=layers[i]||list[0];
        const pick=list.length>1
            ? `<select class="ctl-select" id="${dsk?'mx-side-dpick':'mx-side-kpick'}" aria-label="${esc(dsk?T('plugin.mixer.side_dsk_pick','DSK'):T('plugin.mixer.side_keyer','Keyer'))}">${
                list.map((_,j)=>`<option value="${j}"${off+j===i?' selected':''}>${esc(kName(off+j))}</option>`).join('')}</select>`
            : `<span class="mx-k-name">${esc(kName(off))}</span>`;
        const legacy=legacyEngine;
        // Copier/coller et sauvegardes demandent un moteur 0.23.16 (/keyer/settings, /keyer/preset/*),
        // reconnaissable à `keyer_presets` dans /state ; un moteur plus ancien les MASQUE et le dit.
        // DSK : copier/coller oui (/dsk/<n>/settings), sauvegardes non (elles sont celles des keyers).
        const modern=!legacy&&Array.isArray(s&&s.keyer_presets);
        const withPresets=modern&&!dsk;
        const presets=modern?s.keyer_presets:[];
        const caps=(s&&s.caps)||{};
        const clipOk=!!clipRead();
        const tools=!modern?'':`<div class="mx-k-row mx-k-tools">
                <button type="button" class="ctl-push ctl-push--small" data-kact="copy" data-k="${i}">${esc(T('plugin.mixer.k_copy','Copier les réglages'))}</button>
                <button type="button" class="ctl-push ctl-push--small" data-kact="paste" data-k="${i}"${clipOk?'':' disabled'}
                    title="${esc(T('plugin.mixer.k_paste_tip','Coller les réglages copiés (type, entrées, position, masque, découpe, durée, clean — jamais l\'antenne)'))}">${esc(T('plugin.mixer.k_paste','Coller'))}</button>
            </div>`;
        const presetsHtml=!withPresets?'':`<div class="mx-k-presets">
                <span class="mx-preset-section-label">${esc(T('plugin.mixer.k_presets','Sauvegardes de ce mélangeur'))}</span>
                ${presets.length?`<ul class="mx-k-preset-list">${presets.map(nm=>`<li class="mx-k-preset">
                    <span class="mx-k-preset-name">${esc(nm)}</span>
                    <button type="button" class="ctl-push ctl-push--small" data-kact="recall" data-k="${i}" data-name="${esc(nm)}">${esc(T('plugin.mixer.k_preset_recall','Rappeler'))}</button>
                    <button type="button" class="ctl-push ctl-push--small ctl-push--danger" data-kact="pdelete" data-k="${i}" data-name="${esc(nm)}"
                        aria-label="${esc(T('plugin.mixer.k_preset_delete','Supprimer')+' '+nm)}">${esc(T('plugin.mixer.k_preset_delete','Supprimer'))}</button></li>`).join('')}</ul>`
                    :`<p class="meta">${esc(T('plugin.mixer.k_preset_none','Aucune sauvegarde.'))}</p>`}
                <div class="mx-k-row">
                    <input type="text" id="mx-k-preset-name" maxlength="${caps.keyer_preset_name_max||32}" placeholder="${esc(T('plugin.mixer.k_preset_name','Nom de la sauvegarde'))}"
                        aria-label="${esc(T('plugin.mixer.k_preset_name','Nom de la sauvegarde'))}">
                    <button type="button" class="ctl-push ctl-push--small" data-kact="psave" data-k="${i}">${esc(T('plugin.mixer.k_preset_save','Sauvegarder'))}</button>
                </div></div>`;
        const dskNote=dsk?`<p class="meta">${esc(T('plugin.mixer.dsk_help','Composé après la transition, au-dessus des keyers, jamais sur la sortie CLEAN. TIE : il part avec la prochaine transition du fond.'))}</p>`:'';
        return `<div class="mx-side-khead"><span class="mx-preset-section-label">${esc(dsk?T('plugin.mixer.side_dsk_pick','DSK'):T('plugin.mixer.side_keyer','Keyer'))}</span>${pick}</div>
            ${legacy?`<p class="meta">${esc(T('plugin.mixer.k_legacy','Le moteur déployé ne connaît qu\'un keyer, sans découpe : redéployez le conteneur pour les keyers linear et luma.'))}</p>`:''}
            ${dskNote}
            ${''/* the DVE surface was here before 0.23.81: now under the type and sources */}
            ${keyerDetailHtml(s,k,i,legacy,isDve(k)?dveSurfaceHtml():'')}${kfSideHtml(s,k,i,dsk)}
            ${dsk||k.type==='web'?'':rowPrefsHtml(k,i,legacy,'side')}
            ${tools}${presetsHtml}
            ${(!legacy&&!modern)?`<p class="meta">${esc(T('plugin.mixer.k_presets_stale','Copier/coller et sauvegardes de keyer : redéployez le conteneur.'))}</p>`:''}`;
    }
    function renderSideKeyer(){
        if(!state) return;
        const host=$('#mx-side-keyer');
        if(host){ host.innerHTML=sideKeyerHtml(state); bindKeyers(host); }
        const hd=dskEngine?$('#mx-side-dsk'):null;
        if(hd){ hd.innerHTML=sideKeyerHtml(state,true); bindKeyers(hd); }
        patternKnobsMount(EL);
        keyerKnobsMount(EL);
        dveMount();
        dskPreviewStart();
    }
    // Rotatifs du keyer MOTIF (0.23.47) : catalogue (BobiControls), plus les gestes propres au
    // mélangeur (kKnob). Un geste envoie au plus toutes les 100 ms, et à la fin.
    const PATTERN_KNOBS={
        pattern_size:{label:['plugin.mixer.k_pattern_size','Taille'], min:0, max:1, step:0.01, def:0.5, fmt:'pct'},
        pattern_x:{label:['plugin.mixer.k_pattern_x','X'], min:0, max:1, step:0.01, def:0.5, fmt:'pct'},
        pattern_y:{label:['plugin.mixer.k_pattern_y','Y'], min:0, max:1, step:0.01, def:0.5, fmt:'pct'},
        pattern_soft:{label:['plugin.mixer.k_pattern_soft','Douceur'], min:0, max:1, step:0.01, def:0.10, fmt:'pct'},
        pattern_angle:{label:['plugin.mixer.wipe_angle','Angle'], min:0, max:360, step:1, def:0, fmt:'deg'},
        pattern_repeat:{label:['plugin.mixer.wipe_repeat','Répétition'], min:1, max:16, step:1, def:1, fmt:'int'},
        pattern_border:{label:['plugin.mixer.wipe_border_width','Largeur'], min:0, max:0.5, step:0.005, def:0, fmt:'pct'},
        pattern_border_soft_in:{label:['plugin.mixer.wipe_border_soft_in','Douceur interne'], min:0, max:1, step:0.01, def:0, fmt:'pct',
            tip:['plugin.mixer.k_pattern_bsi_tip','Bord extérieur de la bordure, côté fond']},
        pattern_border_soft_out:{label:['plugin.mixer.wipe_border_soft_out','Douceur externe'], min:0, max:1, step:0.01, def:0, fmt:'pct',
            tip:['plugin.mixer.k_pattern_bso_tip','Bord du fill ; remplace la douceur du motif quand il y a une bordure']}};
    let patternKnobs=[], patternPost={};
    function patternKnobsMount(root){
        patternKnobs.forEach(c=>{ try{ c.destroy(); }catch(_){} }); patternKnobs=[];
        const r=root||EL; if(!r||!window.BobiControls) return;
        r.querySelectorAll('.mx-pknob[data-pf]').forEach(el=>{
            const f=el.dataset.pf, d=PATTERN_KNOBS[f], i=parseInt(el.dataset.k||'0',10), k=layers[i]; if(!d||!k) return;
            if(d.tip&&el.setAttribute) el.setAttribute('title',T(...d.tip));
            const c=window.BobiControls.create('knob', el, {label:T(...d.label), min:d.min, max:d.max, step:d.step, default:d.def,
                value:(k[f]!=null?k[f]:d.def), format:wipeFmt(d.fmt), integer:d.fmt==='int'});
            c.on('input', v=>patternFieldSet(i,f,v,false));
            c.on('change', v=>patternFieldSet(i,f,v,true));
            patternKnobs.push(c);
        });
    }
    function patternFieldSet(i,f,v,final){
        const k=layers[i]; if(!k) return;
        k[f]=v; const key=i+':'+f;
        const send=()=>{ patternPost[key]=null; const b={keyer:i+1}; b[f]=k[f]; keyerPost('pattern',b); };
        if(final){ if(patternPost[key]){ clearTimeout(patternPost[key]); } send(); return; }
        if(!patternPost[key]) patternPost[key]=setTimeout(send,100);
    }
    function sideSet(open){
        sideOpen=!!open;
        try { localStorage.setItem('mx-side-open', sideOpen?'1':'0'); } catch (_) {}
        const o=$('#mx-view-ops'), a=$('#mx-side'), b=$('#mx-side-toggle');
        if(o) o.classList.toggle('side-open', sideOpen);
        if(a) a.hidden=!sideOpen;
        if(b) b.setAttribute('aria-expanded', sideOpen?'true':'false');
    }
    function sideToggle(){ sideSet(!sideOpen); }
    function sideClose(){ sideSet(false); }
    function sideEditKeyer(i){
        i=i|0;
        // « Réglages » tab: the keyer / DSK picker of the section moves the zone (left column) instead.
        if(view==='settings'){ setGo(i<keyers.length?{p:'key', me:meCur, k:i+1}:{p:'dsk', k:i-keyers.length+1}); return; }
        if(dskEngine&&i>=keyers.length){       // une couche DSK : sa rubrique (0.23.52)
            sideDsk=Math.max(0,Math.min(dsks.length-1,i-keyers.length));
            renderSideKeyer();
            sideSecSet('dsk');
            return;
        }
        sideKeyer=Math.max(0,Math.min(keyers.length-1,i));
        try { localStorage.setItem('mx-side-k', String(sideKeyer)); } catch (_) {}
        renderSideKeyer();
        sideSecSet('keyers');
    }
    // Fermer d'un GESTE : glisser vers la droite (au doigt comme à la souris), Échap. Les rotatifs et
    // les champs gardent leurs propres gestes : un glissement qui part d'eux n'est pas compté.
    function sideBindGestures(){
        const a=$('#mx-side'); if(!a||!a.addEventListener) return;
        let sw=null;
        a.addEventListener('pointerdown',e=>{
            const t=e.target;
            if(t&&t.closest&&t.closest('.ctl-knob-hit,input,select,textarea,.mx-dl-table')) return;
            sw={x:e.clientX,y:e.clientY};
        });
        a.addEventListener('pointerup',e=>{
            if(!sw) return; const dx=e.clientX-sw.x, dy=Math.abs(e.clientY-sw.y); sw=null;
            if(dx>70 && dy<dx) sideClose();
        });
        a.addEventListener('pointercancel',()=>{ sw=null; });
        a.addEventListener('keydown',e=>{ if(e.key==='Escape'){ sideClose(); const b=$('#mx-side-toggle'); if(b&&b.focus) b.focus(); } });
    }

    // ─── Keyers amont (0.23.14) ───────────────────────────
    // Au pupitre : une LIGNE COMPACTE par keyer (nom, type en lecture, ON AIR, AUTO, CLEAN, rangées
    // de sources affichées, « Régler »). Dans le panneau : le détail du keyer choisi (type, entrées,
    // fly, masque, découpe, durée de l'AUTO). Contrôles du catalogue partagé (ctl-select, ctl-push,
    // ctl-knob, ctl-readout, ctl-bus--panel).
    const KEYER_TYPES=[
        {v:'dve',    k:'plugin.mixer.ktype_dve',    fb:'DVE (image placée)'},
        {v:'linear', k:'plugin.mixer.ktype_linear', fb:'Linear (fill + key)'},
        {v:'luma',   k:'plugin.mixer.ktype_luma',   fb:'Luma'},
        {v:'chroma', k:'plugin.mixer.ktype_chroma', fb:'Chroma'},
        {v:'pattern',k:'plugin.mixer.ktype_pattern',fb:'Motif'},
        {v:'web',    k:'plugin.mixer.ktype_web',    fb:'Page web'},
    ];
    // Moteur sans caps.keyer_types (avant 0.23.14 de fait) : les trois types d'origine.
    function keyerTypesAvail(){ const ok=engineKeyerTypes||['dve','linear','luma']; return KEYER_TYPES.filter(t=>ok.includes(t.v)); }
    // Couleurs de clé proposées d'un appui (la couleur exacte se règle au sélecteur).
    const CHROMA_SWATCHES=[{v:'#00b140', k:'plugin.mixer.k_swatch_green', fb:'Vert'}, {v:'#0047bb', k:'plugin.mixer.k_swatch_blue', fb:'Bleu'}];
    const KEYER_GROUP_FIELDS={transform:['x','y','scale','border_width'], mask:['left','right','top','bottom'],
                              key:['clip','gain'], rate:['auto_ms','auto_soft'],
                              chroma:['chroma_tol','chroma_soft','chroma_spill'],
                              pattern:['pattern_size','pattern_x','pattern_y','pattern_soft','pattern_angle','pattern_repeat',
                                       'pattern_border','pattern_border_soft_in','pattern_border_soft_out']};
    // Ce qu'on COPIE d'un keyer : ses réglages, jamais son état d'antenne (active, moving, auto).
    const KEYER_COPY_FIELDS=['type','input','key_input','x','y','scale','border_width','clip','gain','invert','auto_ms','clean',
                             'auto_mode','auto_dir','auto_rev','auto_soft','auto_alt',
                             'chroma_color','chroma_tol','chroma_soft','chroma_spill',
                             'pattern','pattern_size','pattern_x','pattern_y','pattern_soft',
                             'pattern_angle','pattern_repeat','pattern_border','pattern_border_color','pattern_border_soft_in','pattern_border_soft_out',
                             'url'];
    // Copier/coller d'un keyer : presse-papiers de la BASE COMMUNE des éditeurs (static/js/editor.js,
    // BobiEditor.clipboard, 0.23.59 — décision du 30/10 : aucune fonction d'édition privée), avec le
    // presse-papiers système pour coller dans un autre poste.
    const CLIP_KIND='bobi.mixer.keyer';
    function defaultKeyer(){
        return {type:'dve', input:0, key_input:0, active:false, moving:false, auto:false, x:0.5, y:0.5, scale:0.30,
                border_width:0, mask:{left:0,right:0,top:0,bottom:0}, clip:0, gain:1, invert:false, auto_ms:500, clean:false,
                auto_mode:'mix', auto_dir:'horizontal', auto_rev:false, auto_soft:0.10, auto_alt:false,
                chroma_color:'#00b140', chroma_tol:0.20, chroma_soft:0.15, chroma_spill:0.50,
                pattern:'iris', pattern_size:0.50, pattern_x:0.5, pattern_y:0.5, pattern_soft:0.10,
                pattern_angle:0, pattern_repeat:1, pattern_border:0, pattern_border_color:'#ffffff', pattern_border_soft_in:0, pattern_border_soft_out:0};
    }
    function keyersFromState(s){
        // Moteur d'avant 0.23.14 : pas de `keyers`, le seul `keyer`.
        const src=(Array.isArray(s.keyers)&&s.keyers.length) ? s.keyers : (s.keyer ? [s.keyer] : []);
        return src.map(layerOf);
    }
    // Une couche (keyer ou DSK) telle que /state la publie → l'objet de l'interface.
    function layerOf(k){
        {
            const d=defaultKeyer(), m=k.mask||{};
            return {type:k.type||'dve', input:k.input??0, key_input:k.key_input??(k.input??0), active:!!k.active,
                    moving:!!k.moving, auto:!!k.auto, x:k.x??d.x, y:k.y??d.y, scale:k.scale??d.scale,
                    border_width:k.border_width??0, mask:{left:m.left||0,right:m.right||0,top:m.top||0,bottom:m.bottom||0},
                    clip:k.clip??0, gain:k.gain??1, invert:!!k.invert, auto_ms:k.auto_ms??d.auto_ms, clean:!!k.clean,
                    auto_mode:k.auto_mode||d.auto_mode, auto_dir:k.auto_dir||d.auto_dir, auto_rev:!!k.auto_rev, auto_alt:!!k.auto_alt,
                    auto_soft:k.auto_soft??d.auto_soft,
                    chroma_color:k.chroma_color||d.chroma_color, chroma_tol:k.chroma_tol??d.chroma_tol,
                    chroma_soft:k.chroma_soft??d.chroma_soft, chroma_spill:k.chroma_spill??d.chroma_spill,
                    pattern:k.pattern||d.pattern, pattern_size:k.pattern_size??d.pattern_size,
                    pattern_x:k.pattern_x??d.pattern_x, pattern_y:k.pattern_y??d.pattern_y,
                    pattern_soft:k.pattern_soft??d.pattern_soft,
                    pattern_angle:k.pattern_angle??d.pattern_angle, pattern_repeat:k.pattern_repeat??d.pattern_repeat,
                    pattern_border:k.pattern_border??d.pattern_border, pattern_border_color:k.pattern_border_color||d.pattern_border_color,
                    pattern_border_soft_in:k.pattern_border_soft_in??d.pattern_border_soft_in,
                    pattern_border_soft_out:k.pattern_border_soft_out??d.pattern_border_soft_out,
                    // couche web (0.23.52) : page, état de son onglet ; DSK : lien (tie)
                    url:k.url||'', web:k.web||null, tie:!!k.tie,
                    // automatique selon la source du fond PGM (0.23.78) : absent d'un moteur plus ancien
                    follow:k.follow===undefined?undefined:!!k.follow, follow_sources:Array.isArray(k.follow_sources)?k.follow_sources:[]};
        }
    }
    function targetsFromState(nt){
        const ks=Array.isArray(nt.keyers) ? nt.keyers.map(Boolean) : [!!nt.keyer];
        while(ks.length<keyers.length) ks.push(false);
        return {bgd:nt.bgd!==false, keyers:ks};
    }
    function kName(i){
        if(i>=keyers.length) return T('plugin.mixer.dsk_name','DSK {n}').replace('{n}',i-keyers.length+1);
        return T('plugin.mixer.k_name','Key {n}').replace('{n}',i+1);
    }
    function isDsk(i){ return i>=keyers.length; }
    // Route d'un réglage de COUCHE : /keyer/<ep> {keyer: n} pour un keyer ; /dsk/<n>/<ep> pour un DSK
    // (0.23.52 — « active » y est « cut »).
    function layerRoute(ep,body){
        const n=body&&body.keyer;
        if(!n||n<=keyers.length) return [`keyer/${ep}`, body];
        const b=Object.assign({},body); delete b.keyer;
        return [`dsk/${n-keyers.length}/${ep==='active'?'cut':ep}`, b];
    }
    // Refus du moteur porteur d'un CODE (0.23.52 : limite de couches web), traduit ici.
    function engineErr(j,status){
        if(j&&j.code==='web_limit') return T('plugin.mixer.err_web_limit','Couches web : {max} au plus sur ce mélangeur — retirez la page d\'une autre couche d\'abord.')
            .replace('{max}', (j.params&&j.params.max)!=null?j.params.max:'?');
        if(j&&j.code==='no_dsk') return T('plugin.mixer.err_no_dsk','Ce mélangeur n\'a pas de DSK.');
        // Plusieurs M/E (0.23.75) : boucle refusée (nommée), M/E hors plage, DSK sur un autre M/E.
        if(j&&j.code==='me_cycle') return T('plugin.mixer.err_me_cycle','Refusé : ce choix fermerait une boucle entre M/E ({cycle}).')
            .replace('{cycle}', (j.params&&j.params.cycle)||'?');
        if(j&&j.code==='me_range') return T('plugin.mixer.err_me_range','Ce mélangeur a {max} M/E.').replace('{max}', (j.params&&j.params.max)!=null?j.params.max:'?');
        if(j&&j.code==='dsk_me1_only') return T('plugin.mixer.err_dsk_me1_only','Les DSK ne vont que sur les sorties du M/E 1 (cette sortie est sur le M/E {me}).')
            .replace('{me}', (j.params&&j.params.me)!=null?j.params.me:'?');
        return (j&&j.error)||('HTTP '+status);
    }
    function kTypeLabel(t){ const d=KEYER_TYPES.find(x=>x.v===t); return d?T(d.k,d.fb):t; }
    function inputOpts(s,sel){
        const n=s.n_inputs||(s.inputs?s.inputs.length:0), inputs=s.inputs||[];
        const loops=nMes>1?meLoopSet(meCur):null;
        return Array.from({length:n},(_,i)=>`<option value="${i}"${sel===i?' selected':''}>#${i+1} — ${esc(inputs[i]||T('plugin.mixer.unwired','non câblé'))}</option>`).join('')
            + meOthers(meCur).map(k=>`<option value="me${k}"${sel==='me'+k?' selected':''}>${esc(T('plugin.mixer.me_src_opt','M/E {k} — programme').replace('{k}',k))}${
                loops.has(k)?' ('+esc(T('plugin.mixer.me_loop_tip','fermerait une boucle entre M/E'))+')':''}</option>`).join('')
            // Black: what a link or a table can set (the select must SAY it, not fall back to #1), and a
            // choice by hand too — the engine takes "black" for a fill or a key (_parse_src).
            + `<option value="black"${isBlack(sel)?' selected':''}>${esc(T('plugin.mixer.src_black','Noir'))}</option>`;
    }
    // Durée en ms ↔ « s:ii » (secondes:images) à la cadence du mélangeur. Saisie : « 1:12 », ou un
    // nombre seul = des IMAGES (convention des pupitres). Sans cadence connue : des ms.
    function fmtDur(ms){
        ms=Math.max(0,Number(ms)||0);
        if(!frameRate) return Math.round(ms)+' ms';
        const n=Math.round(ms*frameRate/1000), sec=Math.floor(n/frameRate), im=n%frameRate;
        return sec+':'+String(im).padStart(2,'0');
    }
    function parseDur(str){
        const t=String(str==null?'':str).trim().replace(/\s*ms$/i,'');
        if(!frameRate) return Math.max(0,parseInt(t,10)||0);
        let n;
        if(t.includes(':')){ const [a,b]=t.split(':'); n=(parseInt(a,10)||0)*frameRate+(parseInt(b,10)||0); }
        else n=parseInt(t,10)||0;
        return Math.max(0,Math.min(10000,Math.round(n*1000/frameRate)));
    }
    function autoModeLabel(m){ return m==='wipe'?T('plugin.mixer.mode_wipe','Wipe'):T('plugin.mixer.mode_dissolve','Mix'); }
    // Rotatif de keyer (0.23.65) : un emplacement, monté par keyerKnobsMount avec le rotatif du
    // CATALOGUE (BobiControls) — glisser, Maj = fin, molette, flèches, double-clic / ↺ = défaut, au
    // doigt comme à la souris. Le geste privé d'avant (pointeur, molette, clavier écrits ici) est retiré.
    function kKnob(i,group,field,label,min,max,step,value,def){
        return `<div class="mx-kknob" data-knob="${field}" data-k="${i||0}" data-group="${group||'transform'}" data-min="${min}" data-max="${max}"
            data-step="${step}" data-default="${def}" data-label="${esc(label)}"></div>`;
    }

    // Rangées de sources par keyer : au choix PAR POSTE (et par mélangeur), masquées par défaut.
    function rowPrefsKey(){ return 'mx-krows:'+(SCOPE||('vmid'+VMID))+(nMes>1&&meCur!==1?':me'+meCur:''); }
    function rowPrefsLoad(){
        try { const v=JSON.parse(localStorage.getItem(rowPrefsKey())||'{}'); return (v&&typeof v==='object')?v:{}; }
        catch (_) { return {}; }
    }
    function rowPref(i){ const p=rowPrefs[String(i)]||{}; return {fill:!!p.fill, key:!!p.key}; }
    function rowPrefSet(i,which,on){
        const p=rowPref(i); p[which]=!!on; rowPrefs[String(i)]=p;
        try { localStorage.setItem(rowPrefsKey(), JSON.stringify(rowPrefs)); } catch (_) {}
        if(state) renderEditor(state);
    }
    function rowPrefsHtml(k,i,legacy,where){
        const p=rowPref(i), lin=k.type==='linear'&&!legacy;
        const btn=(which,label,tip)=>`<button type="button" role="switch" class="ctl-push ctl-push--led ctl-push--small" data-kact="row${which}" data-k="${i}" data-where="${where}"
            aria-pressed="${p[which]?'true':'false'}" title="${esc(tip)}"><span class="ctl-led"></span>${esc(label)}</button>`;
        return `<div class="mx-k-row mx-k-rowprefs">${where==='side'?`<span class="mx-preset-section-label">${esc(T('plugin.mixer.k_rows','Rangées au pupitre'))}</span>`:''}
            ${btn('fill', lin?T('plugin.mixer.k_fill','Fill'):T('plugin.mixer.k_source','Source'), T('plugin.mixer.k_row_fill_tip','Afficher au pupitre la rangée de sources de ce keyer'))}
            ${lin?btn('key', T('plugin.mixer.k_key','Key'), T('plugin.mixer.k_row_key_tip','Afficher au pupitre la rangée key de ce keyer (linear)')):''}</div>`;
    }
    // ─── AUTOMATIQUE SELON LA SOURCE (0.23.78, décisions de Cyril du 28/11) ───────────────────────
    // Une liste de sources par couche, cochée ICI (⚙, rubrique du keyer ou du DSK) : quand le fond PGM
    // de son M/E (le M/E 1 pour un DSK) change, la couche s'allume si la nouvelle source est cochée,
    // s'éteint sinon — au CUT, et avec l'AUTO ou la T-barre. Au pupitre, seulement la puce AUTO de la
    // couche (rien tant qu'aucune source n'est cochée : pupitre de 0.23.77 à l'octet).
    function kfName(i){ return kName(i); }
    function kfChipHtml(k,i){
        if(!k||k.follow===undefined||!(k.follow_sources||[]).length) return '';
        const tip=T('plugin.mixer.kf_chip_tip','{k} : automatique selon la source du fond PGM ({s}) — toucher pour l’activer ou le couper')
            .replace('{k}',kfName(i)).replace('{s}',k.follow_sources.map(srcName).join(', '));
        return `<button type="button" role="switch" class="ctl-push ctl-push--led ctl-push--small mx-kf-chip" data-kact="kfon" data-k="${i}"
            aria-pressed="${k.follow?'true':'false'}" title="${esc(tip)}" aria-label="${esc(tip)}"><span class="ctl-led"></span>${esc(T('plugin.mixer.kf_chip','AUTO'))}</button>`;
    }
    // 0.23.81 (Cyril, 29/11): the rule is set on its own page, « Allumage auto » (Tout le mélangeur) —
    // with 20 inputs and several M/E the list did not fit in a keyer page. Here only a reminder when a
    // rule is on, and the way to that page on this layer.
    function kfSideHtml(s,k,i,dsk){
        if(!k||k.follow===undefined) return '';
        const me=dsk?1:meCur, n=dsk?i-keyers.length+1:i+1, live=autoLive(k);
        return `<div class="mx-k-row mx-kf-remind">${live?`<span class="meta" data-kf-remind="${i}">${esc(T('plugin.mixer.auto_remind','Allumage auto : actif · {s}').replace('{s}',autoSummary(k,me)))}</span>`:''}
                <button type="button" class="ctl-push ctl-push--small" data-auto-open="${dsk?'d':'k'}${n}" onclick="__mx.autoOpen(${me},${dsk?1:0},${n})">${esc(live?T('plugin.mixer.auto_edit','Modifier…'):T('plugin.mixer.auto_link','Allumage auto…'))}</button></div>`;
    }
    // ─── ALLUMAGE AUTO (0.23.81) : one page for every keyer of every M/E and the DSKs ─────────────
    // Left, the layers with a one-line summary of their rule; right, the rule of the one selected:
    // active, trigger (its M/E's PGM background, another M/E's, or the sources on air), mode (on when
    // listed / on except when listed) and the sources — a grid of catalogue keys with a filter and
    // Tout / Aucun / Inverser (they act on the keys the filter shows), made for 20 inputs and more.
    let autoSel=null, autoFilter='', autoSigLast='';
    try { const a=JSON.parse(localStorage.getItem('mx-auto-sel')||'null'); if(a&&typeof a==='object'&&a.n) autoSel=a; } catch (_) {}
    const autoLive=l=>!!(l&&l.follow&&(l.follow_sources||[]).length);
    function kfEngineOn(){ return setMeKeyers(1).concat(setDsks()).some(k=>k&&k.follow!==undefined); }
    function autoLayers(){
        const out=[];
        for(let k=1;k<=nMes;k++) setMeKeyers(k).forEach((x,i)=>out.push({me:k, d:false, n:i+1, lay:x, name:(nMes>1?'M/E '+k+' · ':'')+'KEY '+(i+1)}));
        setDsks().forEach((x,j)=>out.push({me:1, d:true, n:j+1, lay:x, name:'DSK '+(j+1)}));
        return out.filter(x=>x.lay&&x.lay.follow!==undefined);
    }
    const autoSame=(x,z)=>!!(x&&z&&x.me===z.me&&!!x.d===!!z.d&&x.n===z.n);
    function autoCur(){ const all=autoLayers(); return all.find(x=>autoSame(x,autoSel))||all[0]||null; }
    // « #3, #7 », « sauf #1, #2 », « M/E 2 : #3 », « à l'antenne : #5 », or « — » (no rule on).
    function autoSummary(l,me,off){
        if(!(l&&(l.follow_sources||[]).length)) return '—';
        if(off&&!l.follow) return T('plugin.mixer.auto_sum_off','coupée · {s}').replace('{s}',autoSummary(Object.assign({},l,{follow:true}),me));
        if(!autoLive(l)) return '—';
        const list=l.follow_sources.map(srcName).join(', ');
        const body=l.follow_mode==='exclude'?T('plugin.mixer.auto_sum_except','sauf {s}').replace('{s}',list):list;
        const t=l.follow_trigger||'own', m=/^me:(\d+)$/.exec(t);
        if(t==='on_air') return T('plugin.mixer.auto_sum_air','à l\'antenne : {s}').replace('{s}',body);
        if(m&&parseInt(m[1],10)!==me) return T('plugin.mixer.auto_sum_me','M/E {k} : {s}').replace('{k}',m[1]).replace('{s}',body);
        return body;
    }
    function autoSig(){ return JSON.stringify(autoLayers().map(x=>[x.me,x.d,x.n,!!x.lay.follow,(x.lay.follow_sources||[]).map(String),x.lay.follow_trigger||'',x.lay.follow_mode||''])); }
    function autoSrcItems(x){
        const s=state||{}, n=busN(s), inputs=s.inputs||[];
        return Array.from({length:n},(_,i)=>({v:i, lab:'#'+(i+1), sub:inputs[i]||''}))
            .concat(meOthers(x.me).map(k=>({v:'me'+k, lab:'M/E '+k, sub:T('plugin.mixer.auto_src_prog','programme')})))
            .concat([{v:'black', lab:T('plugin.mixer.src_black','Noir'), sub:''}]);
    }
    function autoSecHtml(){
        const all=autoLayers(), x=autoCur();
        if(!x) return `<p class="meta">${esc(T('plugin.mixer.auto_none','Aucun keyer ni DSK.'))}</p>`;
        const l=x.lay, trg0=l.follow_trigger||'own', trg=trg0==='me:'+x.me?'own':trg0, mode=l.follow_mode||'include', sel=new Set((l.follow_sources||[]).map(String));
        const list=all.map(y=>`<button type="button" class="ctl-push ctl-push--row" data-auto-item="${y.d?'d':'k'}${y.n}" data-auto-me="${y.me}" aria-pressed="${autoSame(y,x)?'true':'false'}"
                onclick="__mx.autoPick(${y.me},${y.d?1:0},${y.n})"><span class="ctl-push__lab"><span class="ctl-led${autoLive(y.lay)?' on':''}" data-auto-lamp aria-hidden="true"></span>${esc(y.name)}</span><span class="ctl-push__sub${autoLive(y.lay)?'':' ctl-push__sub--off'}">${esc(autoSummary(y.lay,y.me,true))}</span></button>`).join('');
        const radio=(grp,v,lab,on)=>`<button type="button" role="radio" class="ctl-push ctl-push--led ctl-push--small" data-auto-${grp}="${esc(v)}" aria-checked="${on?'true':'false'}" aria-pressed="${on?'true':'false'}"
                onclick="__mx.autoSet('${grp}','${esc(v)}')"><span class="ctl-led"></span>${esc(lab)}</button>`;
        const trgs=[['own',x.d?T('plugin.mixer.auto_trg_own_dsk','Fond PGM du M/E 1'):T('plugin.mixer.auto_trg_own','Fond PGM de son M/E')]]
            .concat(Array.from({length:nMes},(_,j)=>j+1).filter(k=>k!==x.me).map(k=>['me:'+k,T('plugin.mixer.auto_trg_me','Fond PGM du M/E {k}').replace('{k}',k)]))
            .concat([['on_air',T('plugin.mixer.auto_trg_air','Sources à l\'antenne')]]);
        const f=autoFilter.trim().toLowerCase();
        const keys=autoSrcItems(x).map(it=>{ const v=String(it.v), hay=(it.lab+' '+it.sub).toLowerCase();
            return `<button type="button" role="switch" class="ctl-push ctl-push--led ctl-push--src" data-auto-src="${esc(v)}" data-auto-hay="${esc(hay)}" aria-pressed="${sel.has(v)?'true':'false'}"${f&&!hay.includes(f)?' hidden':''}
                title="${esc(it.sub?it.lab+' '+it.sub:it.lab)}" onclick="__mx.autoSrc('${esc(v)}')"><span class="ctl-led"></span><span class="ctl-push__lab">${esc(it.lab)}</span>${it.sub?`<span class="ctl-push__sub">${esc(it.sub)}</span>`:''}</button>`; }).join('');
        const help=trg==='on_air'?T('plugin.mixer.auto_help_air','Les sources à l\'antenne : ce que compte le tally rouge, ré-entrées comprises, pris là où vont les transitions en cours. Une couche réglée ainsi n\'y compte jamais : elle ne peut pas s\'allumer elle-même.')
            :/^me:/.test(trg)?T('plugin.mixer.auto_help_me','Au CUT du M/E surveillé : sur la même image ; à son AUTO : la couche fait son AUTO sur le temps qui reste ; à sa T-barre : quand elle est validée.')
            :T('plugin.mixer.auto_help_own','Au CUT : sur la même image ; à l\'AUTO ou à la T-barre : avec la transition.');
        return `<div class="mx-auto">
            <div class="mx-auto-list" role="group" aria-label="${esc(T('plugin.mixer.auto_list','Keyers et DSK'))}">${list}</div>
            <div class="mx-auto-rule" data-auto-cur="${x.d?'d':'k'}${x.n}" data-auto-me="${x.me}">
                <div class="mx-k-row"><span class="mx-preset-section-label">${esc(x.name)}</span>
                    <button type="button" role="switch" class="ctl-push ctl-push--led ctl-push--small" data-auto-on aria-pressed="${l.follow?'true':'false'}" onclick="__mx.autoSet('on')"><span class="ctl-led"></span>${esc(T('plugin.mixer.kf_on','Actif'))}</button></div>
                <div class="mx-k-row" role="radiogroup" aria-label="${esc(T('plugin.mixer.auto_trigger','Déclencheur'))}"><span class="ctl-knob-name">${esc(T('plugin.mixer.auto_trigger','Déclencheur'))}</span>${trgs.map(([v,lab])=>radio('trigger',v,lab,trg===v)).join('')}</div>
                <div class="mx-k-row" role="radiogroup" aria-label="${esc(T('plugin.mixer.auto_mode','Mode'))}"><span class="ctl-knob-name">${esc(T('plugin.mixer.auto_mode','Mode'))}</span>${
                    radio('mode','include',T('plugin.mixer.auto_mode_inc','Allumé si la source est cochée'),mode==='include')}${radio('mode','exclude',T('plugin.mixer.auto_mode_exc','Allumé sauf si la source est cochée'),mode==='exclude')}</div>
                <div class="mx-k-row mx-auto-tools">
                    <input type="search" class="mx-auto-filter" data-auto-filter value="${esc(autoFilter)}" placeholder="${esc(T('plugin.mixer.auto_filter','Filtrer : n° ou nom'))}"
                        aria-label="${esc(T('plugin.mixer.auto_filter','Filtrer : n° ou nom'))}" oninput="__mx.autoFilterSet(this.value)">
                    <button type="button" class="ctl-push ctl-push--small" onclick="__mx.autoBulk('all')">${esc(T('plugin.mixer.auto_all','Tout'))}</button>
                    <button type="button" class="ctl-push ctl-push--small" onclick="__mx.autoBulk('none')">${esc(T('plugin.mixer.auto_nothing','Aucun'))}</button>
                    <button type="button" class="ctl-push ctl-push--small" onclick="__mx.autoBulk('invert')">${esc(T('plugin.mixer.auto_invert','Inverser'))}</button></div>
                <div class="mx-auto-srcs" role="group" aria-label="${esc(T('plugin.mixer.kf_sources','Sources qui l’allument'))}">${keys}</div>
                <p class="meta">${esc(help)} ${esc(T('plugin.mixer.auto_help_hand','Un geste à la main tient jusqu\'au prochain changement ; une règle activée ou changée agit au changement suivant.'))}</p>
            </div></div>`;
    }
    function autoRender(){ const el=$('#mx-side-autoon'); if(el) el.innerHTML=autoSecHtml(); autoSigLast=autoSig(); }
    function autoPick(me,d,n){
        autoSel={me, d:!!d, n}; try { localStorage.setItem('mx-auto-sel', JSON.stringify(autoSel)); } catch (_) {}
        autoRender();
    }
    function autoOpen(me,d,n){
        autoSel={me, d:!!d, n}; try { localStorage.setItem('mx-auto-sel', JSON.stringify(autoSel)); } catch (_) {}
        setGo({p:'autoon'});                       // the page lives in the Réglages tab (0.23.81)
        if(view!=='settings') setView('settings');
    }
    function autoRoute(x){ return x.d?[`dsk/${x.n}/follow`,{}]:(x.me===1?['keyer/follow',{keyer:x.n}]:[`me/${x.me}/keyer/follow`,{idx:x.n-1}]); }
    async function autoPost(x,body){
        if(VMID==null) return;
        const [p,b]=autoRoute(x);
        try{
            const r=await fetch(`/api/containers/${VMID}/plugin/${p}`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(Object.assign({},b,body))});
            if(!r.ok){ let j={}; try { j=await r.json(); } catch (_) {} throw new Error(engineErr(j,r.status)); }
            clearError();
        }catch(e){ showError(T('plugin.mixer.auto_err','Allumage auto : {msg}').replace('{msg}', e.message)); }
        fetchState({fullRebuild:false});
    }
    function autoSrcVal(raw){ return /^\d+$/.test(raw)?parseInt(raw,10):raw; }
    function autoSet(what,v){
        const x=autoCur(); if(!x) return;
        const l=x.lay;
        if(what==='on'){ l.follow=!l.follow; autoRender(); kfRefresh(); return autoPost(x,{on:l.follow}); }
        if(what==='trigger'){ l.follow_trigger=v; autoRender(); return autoPost(x,{trigger:v}); }
        if(what==='mode'){ l.follow_mode=v; autoRender(); return autoPost(x,{mode:v}); }
    }
    function autoSrc(raw){
        const x=autoCur(); if(!x) return;
        const l=x.lay, has=(l.follow_sources||[]).map(String).includes(raw), v=autoSrcVal(raw);
        l.follow_sources=has?l.follow_sources.filter(y=>String(y)!==raw):(l.follow_sources||[]).concat([v]);
        autoRender(); autoPost(x,has?{remove:v}:{add:v});
    }
    // Tout / Aucun / Inverser: on the keys the filter shows (all of them without a filter).
    function autoBulk(how){
        const x=autoCur(); if(!x) return;
        const l=x.lay, f=autoFilter.trim().toLowerCase(), shown=autoSrcItems(x).filter(it=>!f||(it.lab+' '+it.sub).toLowerCase().includes(f)).map(it=>String(it.v));
        const cur=new Set((l.follow_sources||[]).map(String));
        shown.forEach(v=>{ if(how==='all') cur.add(v); else if(how==='none') cur.delete(v); else if(cur.has(v)) cur.delete(v); else cur.add(v); });
        const order=autoSrcItems(x).map(it=>String(it.v)), list=order.filter(v=>cur.has(v)).map(autoSrcVal);
        l.follow_sources=list; autoRender(); autoPost(x,{sources:list});
    }
    function autoFilterSet(v){
        autoFilter=String(v||'');
        const f=autoFilter.trim().toLowerCase();
        $all('[data-auto-src]').forEach(b=>{ b.hidden=!!f&&!String(b.dataset.autoHay||'').includes(f); });
    }
    function kfSig(){ return JSON.stringify(layers.map(k=>[k.follow===undefined?null:!!k.follow,(k.follow_sources||[]).map(String),k.follow_trigger||'',k.follow_mode||''])); }
    function keyerRowsHtml(rows,n){
        return rows.length?`<div class="mx-keyer-rows">${rows.map(r=>busRowHtml(r,n)).join('')}</div>`:'';
    }
    // ─── Bloc transition (0.23.18, maquettes du 25/10 : gauche = « C », droite = « A ») ──────────
    // Gauche : transition suivante (une touche par couche, voyant d'antenne au-dessus de chaque
    // keyer), type, motif et sens du volet, puis durée, AUTO et CUT. Droite : keyers INDÉPENDANTS —
    // ON AIR, AUTO et durée propre de chaque keyer, et le DSK (bascule seule : le moteur ne le fond pas).
    function takeBlockHtml(s){
        // État d'antenne au-dessus de chaque touche (maquette C) : « K1 » puis « ON » en rouge
        // d'antenne quand le keyer est à l'antenne — étiquette du catalogue (ctl-flag--2 sous .on2).
        const lamp=(t)=>{
            if(t.key==='bgd') return '<span class="mx-air-state" aria-hidden="true">&#160;</span>';
            const i=parseInt(t.key.slice(1),10), on=!!(keyers[i]&&keyers[i].active);
            return `<span class="mx-air-state${on?' on2':''}" data-lamp="${i}">K${i+1}<span class="ctl-flag ctl-flag--2">ON</span></span>`;
        };
        const tts=targetTypes();
        const next=tts.map(t=>`<div class="mx-next-cell">${lamp(t)}
            <button type="button" class="ctl-bus ctl-bus--panel" data-bus="dsk" data-target="${t.key}" aria-pressed="false"
                aria-label="${esc(T('plugin.mixer.next_aria','Transition suivante : {l}').replace('{l}',t.label))}" onclick="__mx.targetToggle('${t.key}')">
                <span class="ctl-bus-cap">${esc(t.label)}</span></button></div>`).join('');
        const modes=MX_MODE_TYPES.map(m=>`<button type="button" class="ctl-bus ctl-bus--panel" data-bus="dis" data-mode="${m.key}"
                role="radio" aria-checked="false" onclick="__mx.modeIconClick('${m.key}')"><span class="ctl-bus-cap">${esc(T('plugin.mixer.mode_'+m.key,m.label))}</span></button>`).join('');
        const left=`<div class="mx-take-main">
                <span class="mx-preset-section-label">${esc(T('plugin.mixer.next_transition_state','Transition suivante · état'))}</span>
                <div class="mx-next" role="group">${next}</div>
                <div class="mx-take-row">
                    <div class="mx-modes" role="radiogroup" aria-label="${esc(T('plugin.mixer.sec_type','Type'))}">${modes}</div>
                    <div class="mx-wipe-controls" id="mx-wipe-controls" hidden>${wipeIconsHtml()}<button type="button" class="ctl-push ctl-push--small ctl-push--led" id="mx-comp-chip"
                        aria-pressed="${preset.composite?'true':'false'}"${preset.composite?'':' hidden'} onclick="__mx.compOpenFromDesk()"
                        title="${esc(T('plugin.mixer.comp_chip_tip','Le prochain volet est ce volet composé — toucher pour l\'éditer'))}"><span class="ctl-led"></span><span data-chip-name>${esc(T('plugin.mixer.comp_chip','Composé : {name}').replace('{name}',preset.composite||''))}</span></button><span id="mx-dirmodes">${dirModesHtml(preset.wipe.reverse,preset.wipe.alternate,m=>`data-dirmode="${m}" onclick="__mx.dirModeSet('${m}')"`)}</span></div>
                </div>
                <div class="mx-take-row mx-exec">${nMes>1?meLinkedHtml(meCur):''}
                    <label class="ctl-readout ctl-readout--panel mx-dur" title="${esc(frameRate?T('plugin.mixer.duration_si_tip','Durée en secondes:images (« 1:12 »), ou un nombre d\'images'):T('plugin.mixer.duration_ms','Durée (ms)'))}">
                        <input type="text" inputmode="numeric" id="mx-dissolve-ms" value="${esc(frameRate?fmtDur(s.default_dissolve_ms||0):String(s.default_dissolve_ms||0))}"
                            aria-label="${esc(T('plugin.mixer.duration','Durée'))}" onchange="__mx.dissolveMsCommit()"><span class="ctl-unit">${frameRate?'s:im':'ms'}</span></label>
                    <button type="button" class="ctl-bus ctl-bus--panel ctl-bus--action ctl-bus--big btn-dissolve" data-bus="dis" onclick="__mx.take()" aria-label="AUTO">
                        <span class="ctl-bus-cap">AUTO</span></button>
                    <button type="button" class="ctl-bus ctl-bus--panel ctl-bus--action ctl-bus--big btn-cut" data-bus="pgm" onclick="__mx.take(0)" aria-label="Cut">
                        <span class="ctl-bus-cap">CUT</span></button>
                </div>
            </div>`;
        const cols=keyers.map((k,i)=>{
            const name=kName(i);
            const air=`<button type="button" class="ctl-bus ctl-bus--panel" data-bus="dsk" data-kact="onair" data-k="${i}"
                aria-pressed="${k.active?'true':'false'}" aria-label="${esc(name+' ON AIR')}"
                title="${esc(T('plugin.mixer.k_onair_tip','À l\'antenne / hors antenne, sans transition'))}"><span class="ctl-bus-cap">${esc(name)}<small>ON AIR</small></span></button>`;
            const auto=legacyEngine?'<span></span>':`<button type="button" class="ctl-bus ctl-bus--panel ctl-bus--action" data-bus="dis" data-kact="auto" data-k="${i}"
                aria-busy="${k.auto?'true':'false'}" aria-label="${esc(name+' AUTO')}"
                title="${esc(T('plugin.mixer.k_auto_tip','Fondu du keyer sur sa propre durée'))}"><span class="ctl-bus-cap">${esc(name)}<small>AUTO</small></span></button>`;
            const dur=legacyEngine?'<span></span>':`<span class="ctl-readout ctl-readout--panel mx-kdur" data-kdur="${i}" title="${esc(T('plugin.mixer.k_rate','Durée AUTO'))}"><b>${esc(fmtDur(k.auto_ms??500))}</b>${
                autoTypeOk?`<span class="ctl-unit" data-kmode="${i}">${esc(autoModeLabel(k.auto_mode))}</span>`:''}</span>`;
            return {air,auto,dur,kf:kfChipHtml(k,i)};
        });
        // Moteur d'avant 0.23.52 : l'habillage, une bascule seule, en bout de rangée des keyers.
        const dsk={air:`<button type="button" id="mx-dsk-toggle-btn" class="ctl-bus ctl-bus--panel" data-bus="dsk"
                onclick="__mx.dskToggle()" aria-pressed="${s.overlay_enabled?'true':'false'}" aria-label="DSK ON AIR">
                <span class="ctl-bus-cap">DSK<small>ON AIR</small></span></button>`, auto:'<span></span>', dur:'<span></span>'};
        const all=dskEngine?cols:cols.concat([dsk]);
        const right=`<div class="mx-take-keys" role="group" aria-label="${esc(T('plugin.mixer.keyers_indep','Keyers indépendants'))}">
                <span class="mx-preset-section-label">${esc(T('plugin.mixer.keyers_indep','Keyers indépendants'))}</span>
                <div class="mx-keys-grid">${all.map(c=>`<div class="mx-kcol">${c.air}${c.auto}${c.dur}${c.kf||''}</div>`).join('')}</div>
            </div>`;
        return `<div class="mx-take" role="group" aria-label="${esc(T('plugin.mixer.transition_aria','Transition'))}">${left}${right}${nMes>1&&meCur!==1?'':dskRowHtml()}</div>`;
    }
    // Rangée DSK (0.23.52), distincte des keyers, comme sur un ATEM : par DSK, CUT (ON AIR), AUTO (sur
    // sa durée), TIE (part avec la prochaine transition du fond) et la durée de son AUTO.
    function dskRowHtml(){
        if(!dskEngine||!dsks.length) return '';
        const cols=dsks.map((d,j)=>{
            const name=kName(keyers.length+j);
            return {
                air:`<button type="button" class="ctl-bus ctl-bus--panel" data-bus="dsk" data-dact="cut" data-d="${j}"
                    aria-pressed="${d.active?'true':'false'}" aria-label="${esc(name+' CUT')}"
                    title="${esc(T('plugin.mixer.dsk_cut_tip','À l\'antenne / hors antenne, sans transition'))}"><span class="ctl-bus-cap">${esc(name)}<small>ON AIR</small></span></button>`,
                auto:`<button type="button" class="ctl-bus ctl-bus--panel ctl-bus--action" data-bus="dis" data-dact="auto" data-d="${j}"
                    aria-busy="${d.auto?'true':'false'}" aria-label="${esc(name+' AUTO')}"
                    title="${esc(T('plugin.mixer.dsk_auto_tip','Fondu du DSK sur sa propre durée'))}"><span class="ctl-bus-cap">${esc(name)}<small>AUTO</small></span></button>`,
                tie:`<button type="button" class="ctl-bus ctl-bus--panel" data-bus="pvw" data-dact="tie" data-d="${j}"
                    aria-pressed="${d.tie?'true':'false'}" aria-label="${esc(name+' TIE')}"
                    title="${esc(T('plugin.mixer.dsk_tie_tip','Lié : entre ou sort avec la prochaine transition du fond'))}"><span class="ctl-bus-cap">${esc(name)}<small>TIE</small></span></button>`,
                dur:`<span class="ctl-readout ctl-readout--panel mx-kdur" data-ddur="${j}" title="${esc(T('plugin.mixer.k_rate','Durée AUTO'))}"><b>${esc(fmtDur(d.auto_ms??500))}</b></span>`,
                kf:kfChipHtml(d,keyers.length+j)};
        });
        return `<div class="mx-take-dsks" role="group" aria-label="${esc(T('plugin.mixer.dsk_row','DSK'))}">
                <span class="mx-preset-section-label">${esc(T('plugin.mixer.dsk_row','DSK'))}</span>
                <div class="mx-keys-grid">${cols.map(c=>`<div class="mx-kcol">${c.air}${c.auto}${c.tie}${c.dur}${c.kf||''}</div>`).join('')}</div>
            </div>`;
    }
    function dskStripRefresh(){
        dsks.forEach((d,j)=>{
            const c=$(`[data-dact="cut"][data-d="${j}"]`); if(c) c.setAttribute('aria-pressed',d.active?'true':'false');
            const a=$(`[data-dact="auto"][data-d="${j}"]`); if(a) a.setAttribute('aria-busy',d.auto?'true':'false');
            const t=$(`[data-dact="tie"][data-d="${j}"]`); if(t) t.setAttribute('aria-pressed',d.tie?'true':'false');
            const du=$(`[data-ddur="${j}"] b`); if(du&&d.auto_ms!=null) du.textContent=fmtDur(d.auto_ms);
        });
    }
    // Touches de la rangée DSK : CUT (bascule), AUTO, TIE (bascule) → /dsk/<n>/<geste>.
    async function dskButton(j,act){
        const d=dsks[j]; if(!d||VMID==null) return;
        let body={};
        if(act==='cut'){ d.active=!d.active; body={active:d.active}; }
        else if(act==='tie'){ d.tie=!d.tie; body={tie:d.tie}; }
        else if(act==='auto'){ d.auto=true; }
        else return;
        dskStripRefresh();
        try{
            const r=await fetch(`/api/containers/${VMID}/plugin/dsk/${j+1}/${act}`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
            if(!r.ok){ let e={}; try { e=await r.json(); } catch (_) {} throw new Error(engineErr(e,r.status)); }
            clearError();
        }catch(e){ showError(T('plugin.mixer.dsk_err','DSK : {msg}').replace('{msg}', e.message)); }
    }
    // `surf` (0.23.81): the DVE placement surface, put AFTER the type and the sources (they stay on top).
    function keyerDetailHtml(s,k,i,legacy,surf){
        const n=i+1, lin=k.type==='linear', cut=k.type!=='dve';
        const typeSel=legacy?'':`<label class="mx-k-field"><span class="ctl-knob-name">${esc(T('plugin.mixer.k_type','Type'))}</span><select class="ctl-select" data-kact="type" data-k="${i}" aria-label="${esc(T('plugin.mixer.k_type_of','Type du keyer {n}').replace('{n}',n))}">${
            keyerTypesAvail().map(t=>`<option value="${t.v}"${k.type===t.v?' selected':''}>${esc(T(t.k,t.fb))}</option>`).join('')}</select></label>`;
        const web=k.type==='web';
        const fill=web?'':`<label class="mx-k-field"><span class="ctl-knob-name">${esc(lin?T('plugin.mixer.k_fill','Fill'):T('plugin.mixer.k_source','Source'))}</span>
            <select class="ctl-select" data-kact="input" data-k="${i}">${inputOpts(s,k.input)}</select></label>`;
        const key=(lin&&!legacy)?`<label class="mx-k-field"><span class="ctl-knob-name">${esc(T('plugin.mixer.k_key','Key'))}</span>
            <select class="ctl-select" data-kact="key_input" data-k="${i}">${inputOpts(s,k.key_input)}</select></label>`:'';
        const fly=[kKnob(i,'transform','x','X',0,1,0.01,k.x,0.5), kKnob(i,'transform','y','Y',0,1,0.01,k.y,0.5),
                   kKnob(i,'transform','scale',T('plugin.mixer.keyer_size','Taille'),0.05,1,0.01,k.scale,1)];
        if(k.type==='dve') fly.push(kKnob(i,'transform','border_width',T('plugin.mixer.keyer_border','Bordure'),0,30,1,k.border_width,0));
        const mask=legacy?[]:[['left','plugin.mixer.k_mask_l','Masque G'],['right','plugin.mixer.k_mask_r','Masque D'],
                              ['top','plugin.mixer.k_mask_t','Masque H'],['bottom','plugin.mixer.k_mask_b','Masque B']]
            .map(([f,kk,fb])=>kKnob(i,'mask',f,T(kk,fb),0,1,0.01,k.mask[f],0));
        const invertBtn=`<button type="button" role="switch" class="ctl-push ctl-push--led ctl-push--small" data-kact="invert" data-k="${i}" aria-pressed="${k.invert?'true':'false'}"><span class="ctl-led"></span>${esc(T('plugin.mixer.k_invert','Inverser'))}</button>`;
        const lumaCut=k.type==='linear'||k.type==='luma'||web;
        const shape=(cut&&!legacy)?(lumaCut?[kKnob(i,'key','clip',T('plugin.mixer.k_clip','Seuil'),0,1,0.01,k.clip,0),
                                    kKnob(i,'key','gain',T('plugin.mixer.k_gain','Gain'),0.1,20,0.1,k.gain,1),
            invertBtn]:k.type==='chroma'?keyerChromaHtml(k,i,invertBtn):k.type==='pattern'?keyerPatternHtml(k,i,invertBtn):[invertBtn]):[];
        return `<div class="mx-keyer-detail" data-k="${i}">
            <div class="mx-k-row">${typeSel}${fill}${key}</div>${surf?`
            ${surf}`:''}
            ${web?webLayerHtml(k,i):''}
            <div class="mx-k-row mx-k-knobs">${fly.join('')}</div>
            ${mask.length?`<div class="mx-k-row mx-k-knobs"><span class="mx-preset-section-label">${esc(T('plugin.mixer.k_mask','Masque'))}</span>${mask.join('')}</div>`:''}
            ${shape.length?`<div class="mx-k-row mx-k-knobs"><span class="mx-preset-section-label">${esc(k.type==='chroma'?T('plugin.mixer.k_chroma','Clé chroma'):k.type==='pattern'?T('plugin.mixer.k_pattern','Motif'):T('plugin.mixer.k_shape','Découpe'))}</span>${shape.join('')}</div>`:''}
            ${legacy?'':keyerAutoHtml(k,i)}
        </div>`;
    }
    // Couche WEB (0.23.52) : l'URL de la page (fill = sa couleur, alpha = sa transparence), son
    // aperçu et l'état de son onglet (chargée, erreur, cadence de capture mesurée).
    function webPreviewPath(i){ return isDsk(i)?`dsk/${i-keyers.length+1}/preview.png`:`keyer/${i+1}/preview.png`; }
    function webStatusText(k){
        const w=k.web||{}, eng=(state&&state.web_engine)||{};
        if(!k.url) return T('plugin.mixer.web_none','Aucune page : saisissez une URL.');
        if(eng.state==='unavailable') return T('plugin.mixer.web_unavailable','Navigateur absent de l\'image du conteneur : la page ne peut pas être rendue.');
        if(w.error) return T('plugin.mixer.web_error','Page en erreur : {e}').replace('{e}', w.error);
        if(!w.loaded) return T('plugin.mixer.web_loading','Chargement de la page…');
        return T('plugin.mixer.web_ok','Page rendue · {fps} captures/s · capture {ms} ms')
            .replace('{fps}', w.fps!=null?w.fps:'—').replace('{ms}', w.capture_ms!=null?w.capture_ms:'—');
    }
    function webLayerHtml(k,i){
        const max=(state&&state.web_layers_max!=null)?state.web_layers_max:null;
        return `<div class="mx-k-row mx-k-web">
                <label class="mx-k-field mx-k-url"><span class="ctl-knob-name">${esc(T('plugin.mixer.web_url','URL de la page'))}</span>
                    <input type="text" data-kurl="${i}" value="${esc(k.url||'')}" placeholder="https://…"
                        aria-label="${esc(T('plugin.mixer.web_url_of','URL de la page de {k}').replace('{k}',kName(i)))}"></label>
                <button type="button" class="ctl-push ctl-push--small" data-kact="weburl" data-k="${i}">${esc(T('plugin.mixer.apply','Appliquer'))}</button>
            </div>
            <p class="meta mx-web-status" data-webst="${i}">${esc(webStatusText(k))}${max!=null?' · '+esc(T('plugin.mixer.web_limit_note','{n}/{max} couches web').replace('{n}', state.web_layers||0).replace('{max}', max)):''}</p>
            ${k.url?`<div class="mx-dsk-preview-wrap"><img class="mx-dsk-preview" data-preview="${webPreviewPath(i)}" alt="${esc(T('plugin.mixer.web_preview','Aperçu de la page'))}"></div>`:''}`;
    }
    function webStatusRefresh(){
        layers.forEach((k,i)=>{ const p=$(`[data-webst="${i}"]`); if(p&&k.type==='web'){
            const max=(state&&state.web_layers_max!=null)?state.web_layers_max:null;
            p.textContent=webStatusText(k)+(max!=null?' · '+T('plugin.mixer.web_limit_note','{n}/{max} couches web').replace('{n}', state.web_layers||0).replace('{max}', max):'');
        } });
    }
    // Keyer CHROMA (0.23.22) : couleur de clé (sélecteur de couleur + teintes proposées), tolérance,
    // douceur, débordement, inversion. La couleur est convertie dans la colorimétrie du moteur ; s'il
    // la SUPPOSE (non déclarée), on le dit ici.
    function keyerChromaHtml(k,i,invertBtn){
        const col=String(k.chroma_color||'#00b140').toLowerCase();
        const pick=`<label class="mx-k-field"><span class="ctl-knob-name">${esc(T('plugin.mixer.k_chroma_color','Couleur de clé'))}</span>
            <input type="color" class="ctl-color" data-kact="ccolor" data-k="${i}" value="${esc(col)}"
                aria-label="${esc(T('plugin.mixer.k_chroma_color_of','Couleur de clé du keyer {n}').replace('{n}',i+1))}"></label>`;
        const sw=CHROMA_SWATCHES.map(c=>`<button type="button" class="ctl-push ctl-push--small" data-kact="cswatch" data-k="${i}" data-v="${c.v}"
            aria-pressed="${col===c.v?'true':'false'}"><span class="ctl-swatch" style="background:${c.v}"></span>${esc(T(c.k,c.fb))}</button>`).join('');
        const note=keyColorAssumed?`<p class="meta">${esc(T('plugin.mixer.k_chroma_assumed','Colorimétrie non déclarée : la couleur de clé est convertie en BT.709.'))}</p>`:'';
        return [pick, sw,
                kKnob(i,'chroma','chroma_tol',T('plugin.mixer.k_chroma_tol','Tolérance'),0,1,0.01,k.chroma_tol,0.20),
                kKnob(i,'chroma','chroma_soft',T('plugin.mixer.k_chroma_soft','Douceur'),0,1,0.01,k.chroma_soft,0.15),
                kKnob(i,'chroma','chroma_spill',T('plugin.mixer.k_chroma_spill','Débordement'),0,1,0.01,k.chroma_spill,0.50),
                invertBtn, note];
    }
    // Keyer MOTIF (0.23.22) : forme (motifs du volet + boîte), taille, position, douceur, inversion.
    // La forme est posée en coordonnées ÉCRAN : elle découpe le fill là où il est.
    // 0.23.44 : formes du volet (linéaire = barre, à angle), angle, répétition, bordure (couleur sous le
    // fill ; douceur interne = côté fond, externe = côté fill, qui remplace alors la douceur du motif).
    function keyerPatternHtml(k,i,invertBtn){
        const icons=`<div class="ctl-shape-row" role="radiogroup" aria-label="${esc(T('plugin.mixer.k_pattern','Motif'))}">${
            MX_WIPE_TYPES.map(w=>{ const on=shapeOn(w.key,k.pattern,k.pattern_angle); return `<button type="button" class="ctl-shape" data-kact="pshape" data-k="${i}" data-v="${w.key}"
                role="radio" aria-checked="${on?'true':'false'}" aria-label="${esc(w.label)}" title="${esc(w.label)}">${wipeIconSvg(w.key)}</button>`; }).join('')}</div>`;
        const col=String(k.pattern_border_color||'#ffffff').toLowerCase();
        const pick=`<label class="mx-k-field"><span class="ctl-knob-name">${esc(T('plugin.mixer.wipe_border_color','Couleur'))}</span>
            <input type="color" class="ctl-color" data-kact="pbcolor" data-k="${i}" value="${esc(col)}"
                aria-label="${esc(T('plugin.mixer.k_pattern_border_color_of','Couleur de la bordure du motif du keyer {n}').replace('{n}',i+1))}"></label>`;
        const pk=f=>`<div class="mx-pknob" data-k="${i}" data-pf="${f}"></div>`;
        return [icons, ...['pattern_size','pattern_x','pattern_y','pattern_soft','pattern_angle','pattern_repeat'].map(pk),
                invertBtn,
                `<span class="mx-preset-section-label">${esc(T('plugin.mixer.wipe_border','Bordure'))}</span>`,
                ...['pattern_border','pattern_border_soft_in','pattern_border_soft_out'].map(pk),
                pick];
    }
    // AUTO propre du keyer (0.23.19) : durée, et type — fondu (Mix) ou volet (Wipe, mêmes motifs que
    // le fond, avec sens et douceur). Moteur sans `keyer_auto_modes` : la durée seule.
    function keyerAutoHtml(k,i){
        // Pas du rotatif = UNE IMAGE quand la cadence est connue (sinon 50 ms, comme avant).
        const dur=kKnob(i,'rate','auto_ms',T('plugin.mixer.k_rate','Durée AUTO'),0,10000,frameRate?1000/frameRate:50,k.auto_ms,500);
        if(!autoTypeOk) return `<div class="mx-k-row mx-k-knobs"><span class="mx-preset-section-label">AUTO</span>${dur}</div>`;
        const modes=['mix','wipe'].map(m=>`<button type="button" class="ctl-push ctl-push--small ctl-push--led" data-kact="amode" data-k="${i}" data-v="${m}"
            aria-pressed="${k.auto_mode===m?'true':'false'}"><span class="ctl-led"></span>${esc(autoModeLabel(m))}</button>`).join('');
        const wipe=k.auto_mode!=='wipe'?'':`<div class="ctl-shape-row" role="radiogroup" aria-label="${esc(T('plugin.mixer.sec_pattern','Motif'))}">${
            MX_WIPE_TYPES.map(w=>`<button type="button" class="ctl-shape" data-kact="adir" data-k="${i}" data-v="${w.key}"
                role="radio" aria-checked="${k.auto_dir===w.key?'true':'false'}" aria-label="${esc(w.label)}" title="${esc(w.label)}">${wipeIconSvg(w.key)}</button>`).join('')}</div>
            ${dirModesHtml(k.auto_rev,k.auto_alt,m=>`data-kact="adirmode" data-k="${i}" data-v="${m}"`)}
            ${kKnob(i,'rate','auto_soft',T('plugin.mixer.softness','Douceur'),0,1,0.01,k.auto_soft,0.10)}`;
        return `<div class="mx-k-row mx-k-knobs mx-k-auto"><span class="mx-preset-section-label">AUTO</span>
            <div class="mx-modes" role="radiogroup" aria-label="${esc(T('plugin.mixer.k_auto_type','Type de l\'AUTO'))}">${modes}</div>${dur}</div>
            ${wipe?`<div class="mx-k-row mx-k-knobs">${wipe}</div>`:''}`;
    }
    function bindKeyers(root){
        const r=root||EL; if(!r) return;
        r.querySelectorAll('[data-kact]').forEach(el=>{
            const i=parseInt(el.dataset.k,10), act=el.dataset.kact;
            if(el.tagName==='SELECT'||el.tagName==='INPUT') el.addEventListener('change',()=>keyerSelect(i,act,el.value));
            else el.addEventListener('click',()=>keyerButton(i,act,el));
        });
        const pk=r.querySelector('#mx-side-kpick');
        if(pk&&pk.addEventListener) pk.addEventListener('change',()=>sideEditKeyer(parseInt(pk.value,10)));
        const pd=r.querySelector('#mx-side-dpick');
        if(pd&&pd.addEventListener) pd.addEventListener('change',()=>sideEditKeyer(keyers.length+parseInt(pd.value,10)));
        r.querySelectorAll('[data-dact]').forEach(el=>{
            el.addEventListener('click',()=>dskButton(parseInt(el.dataset.d,10), el.dataset.dact));
        });
    }
    function keyerStripRefresh(){
        dskStripRefresh();
        keyers.forEach((k,i)=>{
            const on=$(`[data-kact="onair"][data-k="${i}"]`); if(on) on.setAttribute('aria-pressed',k.active?'true':'false');
            const lp=$(`[data-lamp="${i}"]`); if(lp) lp.classList.toggle('on2',!!k.active);
            const du=$(`[data-kdur="${i}"] b`); if(du&&k.auto_ms!=null) du.textContent=fmtDur(k.auto_ms);
            const dm=$(`[data-kmode="${i}"]`); if(dm) dm.textContent=autoModeLabel(k.auto_mode);
            const au=$(`[data-kact="auto"][data-k="${i}"]`); if(au) au.setAttribute('aria-busy',k.auto?'true':'false');
            const iv=$(`[data-kact="invert"][data-k="${i}"]`); if(iv) iv.setAttribute('aria-pressed',k.invert?'true':'false');
            const cl=$(`[data-kact="clean"][data-k="${i}"]`); if(cl) cl.setAttribute('aria-pressed',k.clean?'true':'false');
            const xs=$(`[data-xp-sub="${i}"]`); if(xs) xs.textContent=xpSub(k);
        });
    }
    // Touches des rangées de sources (BGD A / BGD B / keyers) : état allumé, câblage, libellé.
    function busRefresh(s){
        xpInputs=s.inputs||[];
        busRowsRender(s);
    }
    async function keyerPost(ep,body){
        if(VMID==null) return false;
        const [path,b]=layerRoute(ep,body);
        try{
            const r=await fetch(`/api/containers/${VMID}/plugin/${path}`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(meBody(path,b))});
            if(!r.ok){ let j={}; try { j=await r.json(); } catch (_) {} throw new Error(engineErr(j,r.status)); }
            clearError(); return true;
        }catch(e){ showError(T('plugin.mixer.k_err','Keyer : {msg}').replace('{msg}', e.message)); return false; }
    }
    async function keyerPostJson(ep,body){
        if(VMID==null) return null;
        const [path,b]=layerRoute(ep,body);
        try{
            const r=await fetch(`/api/containers/${VMID}/plugin/${path}`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(meBody(path,b))});
            let j={}; try { j=await r.json(); } catch (_) {}
            if(!r.ok) throw new Error(engineErr(j,r.status));
            clearError(); return j||{};
        }catch(e){ showError(T('plugin.mixer.k_err','Keyer : {msg}').replace('{msg}', e.message)); return null; }
    }
    async function keyerKnobCommit(i,g){
        const k=layers[i]; if(!k) return;
        const src=g==='mask'?k.mask:k, body={keyer:i+1};
        (KEYER_GROUP_FIELDS[g]||[]).forEach(f=>{ body[f]=src[f]; });
        await keyerPost(g, body);
        if(_dve) _dve.memoriser();     // un réglage aux rotatifs s'annule comme un geste de la surface
    }
    async function keyerSelect(i,act,v){
        const k=layers[i]; if(!k) return;
        if(act==='type'){
            k.type=v; await keyerPost('type',{keyer:i+1, type:v});
            await fetchState({fullRebuild:true});   // les réglages affichés dépendent du type
            return;
        }
        if(act==='ccolor'){
            k.chroma_color=String(v||'').toLowerCase(); await keyerPost('chroma',{keyer:i+1, chroma_color:k.chroma_color});
            renderSideKeyer();
            return;
        }
        if(act==='pbcolor'){
            k.pattern_border_color=String(v||'').toLowerCase(); await keyerPost('pattern',{keyer:i+1, pattern_border_color:k.pattern_border_color});
            return;
        }
        const n=(meOf(v)||isBlack(v))?String(v):parseInt(v,10), body={keyer:i+1}; k[act]=n; body[act]=n;
        busRefresh(state||{});
        await keyerPost('input', body);
    }
    // Appui sur une touche d'une rangée de sources de keyer (fill ou key).
    function keyerRowPick(i,field,j){
        const k=layers[i]; if(!k) return;
        k[field]=j; if(state) busRefresh(state);
        const sel=$(`select[data-kact="${field}"][data-k="${i}"]`); if(sel) sel.value=String(j);
        const body={keyer:i+1}; body[field]=j;
        keyerPost('input', body);
    }
    function keyerSettingsOf(k){
        const d={}; KEYER_COPY_FIELDS.forEach(f=>{ d[f]=k[f]; }); d.mask=Object.assign({},k.mask); return d;
    }
    // {v, settings, from} si le presse-papiers porte un keyer, sinon null. Ancien format système
    // ({kind, v, settings} sans enveloppe) : la base le rend comme sa propre donnée.
    function clipOf(c){ const d=c&&c.data; return (d&&d.settings&&typeof d.settings==='object')?d:null; }
    function clipRead(){
        const E=window.BobiEditor;
        return E&&E.clipboard ? clipOf(E.clipboard.get(CLIP_KIND)) : null;
    }
    function keyerCopy(i){
        const k=layers[i]; if(!k) return;
        window.BobiEditor.clipboard.put(CLIP_KIND, {v:1, settings:keyerSettingsOf(k), from:kName(i)}, {system:true});
        TOAST(T('plugin.mixer.k_copied','Réglages du {name} copiés').replace('{name}', kName(i)));
        $all('[data-kact="paste"]').forEach(b=>{ b.disabled=false; b.removeAttribute('disabled'); });
    }
    async function keyerPaste(i){
        const clip=clipOf(await window.BobiEditor.clipboard.read(CLIP_KIND));
        if(!clip){ showError(T('plugin.mixer.k_paste_none','Rien à coller : copiez d\'abord un keyer.')); return; }
        const settings={}; KEYER_COPY_FIELDS.forEach(f=>{ if(f in clip.settings) settings[f]=clip.settings[f]; });
        if(clip.settings.mask) settings.mask=clip.settings.mask;
        const j=await keyerPostJson('settings',{keyer:i+1, settings});
        if(!j) return;
        TOAST(T('plugin.mixer.k_pasted','Réglages collés sur {name}').replace('{name}', kName(i))
              + ((j.skipped&&j.skipped.length)?' — '+T('plugin.mixer.k_skipped','champs non appliqués : {f}').replace('{f}', j.skipped.join(', ')):''));
        await fetchState({fullRebuild:true});
    }
    async function keyerPresetSave(i){
        const inp=$('#mx-k-preset-name'), nm=((inp&&inp.value)||'').trim();
        if(!nm){ showError(T('plugin.mixer.k_preset_need_name','Donnez un nom à la sauvegarde.')); return; }
        const j=await keyerPostJson('preset/save',{keyer:i+1, name:nm});
        if(!j) return;
        TOAST(T('plugin.mixer.k_preset_saved','Sauvegarde « {name} » enregistrée').replace('{name}', j.name||nm));
        await fetchState({fullRebuild:false}); renderSideKeyer();
    }
    async function keyerPresetRecall(i,nm){
        const j=await keyerPostJson('preset/recall',{keyer:i+1, name:nm});
        if(!j) return;
        TOAST(T('plugin.mixer.k_preset_recalled','« {name} » rappelée sur {k}').replace('{name}', nm).replace('{k}', kName(i))
              + ((j.skipped&&j.skipped.length)?' — '+T('plugin.mixer.k_skipped','champs non appliqués : {f}').replace('{f}', j.skipped.join(', ')):''));
        await fetchState({fullRebuild:true});
    }
    async function keyerPresetDelete(nm){
        const j=await keyerPostJson('preset/delete',{name:nm});
        if(!j) return;
        await fetchState({fullRebuild:false}); renderSideKeyer();
    }
    function keyerButton(i,act,el){
        const k=layers[i]; if(!k) return;
        if(act==='onair'){ k.active=!k.active; keyerStripRefresh(); if(i===0) keyerRefreshActiveUi(); keyerPost('active',{keyer:i+1, active:k.active}); }
        else if(act==='auto'){ k.auto=true; keyerStripRefresh(); keyerPost('auto',{keyer:i+1}); }
        else if(act==='invert'){ k.invert=!k.invert; keyerStripRefresh(); keyerPost('key',{keyer:i+1, invert:k.invert}); }
        else if(act==='amode'){ const v=el&&el.dataset.v; if(!v||v===k.auto_mode) return; k.auto_mode=v; keyerPost('rate',{keyer:i+1, auto_mode:v}); renderSideKeyer(); keyerStripRefresh(); }
        else if(act==='adir'){ const v=el&&el.dataset.v; if(!v) return; k.auto_dir=v; keyerPost('rate',{keyer:i+1, auto_dir:v}); renderSideKeyer(); }
        else if(act==='adirmode'){
            const m=el&&el.dataset.v;
            if(m==='norm'){ k.auto_rev=false; k.auto_alt=false; } else if(m==='rev'){ k.auto_rev=true; k.auto_alt=false; } else if(m==='nr') k.auto_alt=true; else return;
            keyerPost('rate',{keyer:i+1, auto_rev:k.auto_rev, auto_alt:k.auto_alt}); renderSideKeyer();
        }
        else if(act==='cswatch'){ const v=el&&el.dataset.v; if(!v) return; k.chroma_color=v; keyerPost('chroma',{keyer:i+1, chroma_color:v}); renderSideKeyer(); }
        else if(act==='pshape'){
            const v=el&&el.dataset.v; if(!v) return;
            if(v in MX_LEGACY_ANGLES){ k.pattern='linear'; k.pattern_angle=MX_LEGACY_ANGLES[v]; } else k.pattern=v;
            keyerPost('pattern',{keyer:i+1, pattern:v}); renderSideKeyer();
        }
        else if(act==='clean'){ k.clean=!k.clean; keyerStripRefresh(); keyerPost('clean',{keyer:i+1, clean:k.clean}); }
        else if(act==='weburl'){
            const inp=$(`[data-kurl="${i}"]`), url=((inp&&inp.value)||'').trim();
            keyerPost('web',{keyer:i+1, url}).then(ok=>{ if(ok){ k.url=url; fetchState({fullRebuild:true}); } });
        }
        else if(act==='edit') sideEditKeyer(i);
        else if(act==='rowfill') rowPrefSet(i,'fill',!rowPref(i).fill);
        else if(act==='rowkey') rowPrefSet(i,'key',!rowPref(i).key);
        else if(act==='copy') keyerCopy(i);
        else if(act==='paste') keyerPaste(i);
        else if(act==='psave') keyerPresetSave(i);
        else if(act==='recall') keyerPresetRecall(i, el&&el.dataset.name);
        else if(act==='pdelete') keyerPresetDelete(el&&el.dataset.name);
        else if(act==='kfon'){ k.follow=!k.follow; kfRefresh(); keyerPost('follow',{keyer:i+1, on:k.follow}); }
    }
    // Puces AUTO et interrupteurs du ⚙ (0.23.78) : état allumé, sans refaire la page.
    function kfRefresh(){ layers.forEach((k,i)=>{ $all(`[data-kact="kfon"][data-k="${i}"]`).forEach(b=>b.setAttribute('aria-pressed',k.follow?'true':'false')); }); }

    // ─── Entrées & délais ─────────────────────────────────
    function setView(v){
        const was=view;
        view = (v==='delays'||v==='settings') ? v : 'ops';
        try { localStorage.setItem('mx-view', view); } catch (_) {}
        // « Réglages » tab: its sections are the side panel's own, mounted on one side only — moving
        // in or out of the tab rebuilds the page with them where they belong (setEnter / setLeave).
        if((was==='settings')!==(view==='settings')){
            if(view==='settings') setEnter(); else setLeave();
            setRerender(); syncDecorate(state);
            if(view==='settings'&&sideSecCur()==='transitions'&&VMID!=null) libLoad();
            return;
        }
        $all('.tabs [data-view]').forEach(b=>{const on=b.dataset.view===view; b.classList.toggle('active',on); b.setAttribute('aria-selected',on?'true':'false');});
        const o=$('#mx-view-ops'), d=$('#mx-view-delays');
        if(o) o.hidden = view!=='ops';
        if(d) d.hidden = view!=='delays';
        if(view==='delays') renderDelays(state);
        syncDecorate(state);
    }
    function imgs(n){ return n===1 ? T('plugin.mixer.dl_1img','1 image') : T('plugin.mixer.dl_nimg','{n} images').replace('{n}', n); }
    function delayLabel(n){ return n===0 ? T('plugin.mixer.dl_fastest','0 — au plus rapide') : imgs(n); }
    async function delaysCall(body){
        if(VMID==null) return;
        try{
            const r=await fetch(`/api/containers/${VMID}/plugin/delays`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
            if(!r.ok){
                // Refus du moteur = un CODE (renommage : unknown_group, name_required, name_taken), traduit ici.
                const j=await r.json().catch(()=>({})), code=j&&j.error;
                const msgs={unknown_group:T('plugin.mixer.dl_err_unknown_group','ce groupe n\'existe plus'),
                    name_required:T('plugin.mixer.dl_name_required','Donnez un nom au groupe.'),
                    name_taken:T('plugin.mixer.dl_err_name_taken','ce nom est déjà pris par un autre groupe')};
                throw new Error(msgs[code]||code||('HTTP '+r.status));
            }
            clearError();
        }catch(e){ showError(T('plugin.mixer.dl_err','Délais refusés : {msg}').replace('{msg}', e.message)); }
        await fetchState({fullRebuild:false});
        renderDelays(state);
    }
    // ── Arrivées (0.23.21) : à quel moment de son créneau la 1ʳᵉ tranche de chaque image arrive.
    // Point = arrivée habituelle (médiane, 4 s), barre = du 5ᵉ centile au pire cas, trait =
    // échéance de son délai : (délai + ½) créneau, l'instant où le mélangeur cesse d'attendre.
    // Échelle COMMUNE à toutes les lignes (X, X+1, X+2 au moins), élargie si une entrée arrive plus
    // tard. Moteur antérieur à 0.23.21 : pas de champ `arrival`, colonnes vides.
    function fmtMs(v){
        try { return v.toLocaleString(document.documentElement.lang||undefined,{minimumFractionDigits:1,maximumFractionDigits:1}); }
        catch(_){ return v.toFixed(1); }
    }
    function arrScale(list, slotMs){
        let lo=0, hi=3*slotMs;
        list.forEach(({a,dl})=>{
            hi=Math.max(hi, dl+slotMs/4);
            if(a&&a.n){ lo=Math.min(lo, a.lo); hi=Math.max(hi, a.max+slotMs/8); }
        });
        const start=Math.floor(lo/slotMs)*slotMs, n=Math.min(10, Math.max(3, Math.ceil((hi-start)/slotMs)));
        return {start, n, span:n*slotMs, slotMs};
    }
    function arrPct(sc, ms){ return Math.max(0, Math.min(100, (ms-sc.start)/sc.span*100)).toFixed(2)+'%'; }
    function arrBands(sc){
        return Array.from({length:sc.n},(_,j)=>`<span class="mx-arr-band" style="left:${arrPct(sc, sc.start+j*sc.slotMs)};width:${(100/sc.n).toFixed(2)}%"></span>`).join('');
    }
    function arrAxisHtml(sc){
        const first=Math.round(sc.start/sc.slotMs);
        return `<div class="mx-arr mx-arr-axis" aria-hidden="true">${Array.from({length:sc.n},(_,j)=>{
            const k=first+j; return `<span style="left:${arrPct(sc, sc.start+j*sc.slotMs)}">${k===0?'X':(k>0?'X+'+k:'X'+k)}</span>`;
        }).join('')}</div>`;
    }
    function arrKind(a, dl){ return a.med>dl ? 'late' : (a.max>dl ? 'warn' : 'ok'); }
    function arrCellHtml(a, dl, sc){
        if(!a) return '<span class="meta">—</span>';
        if(a.offgrid) return `<span class="meta">${esc(T('plugin.mixer.dl_st_offgrid','hors grille'))}</span>`;
        if(!a.n) return `<span class="meta">${esc(T('plugin.mixer.dl_arr_none','pas de mesure'))}</span>`;
        const k=arrKind(a, dl);
        const aria=T('plugin.mixer.dl_arr_aria','Arrivée habituelle {med} ms, pire cas {max} ms, échéance {dl} ms')
            .replace('{med}', fmtMs(a.med)).replace('{max}', fmtMs(a.max)).replace('{dl}', fmtMs(dl));
        return `<div class="mx-arr-cell"><div class="mx-arr" role="img" aria-label="${esc(aria)}">${arrBands(sc)}
            <span class="mx-arr-dl" style="left:${arrPct(sc, dl)}"></span>
            <span class="mx-arr-bar mx-arr-${k}" style="left:${arrPct(sc, a.lo)};width:calc(${arrPct(sc, a.max)} - ${arrPct(sc, a.lo)})"></span>
            <span class="mx-arr-dot mx-arr-${k}" data-arr="${k}" style="left:${arrPct(sc, a.med)}"></span></div>
            <span class="mx-arr-ms mx-arr-${k}">${esc(fmtMs(a.med))}</span></div>`;
    }
    // Dérive : une médiane toutes les `step` secondes sur 60 s ; pente par moindres carrés.
    function trendSlope(tr, step){
        const pts=tr.map((v,j)=>[j*step/60, v]).filter(p=>p[1]!==null&&p[1]!==undefined);
        if(pts.length<5) return null;
        const n=pts.length, mx=pts.reduce((a,p)=>a+p[0],0)/n, my=pts.reduce((a,p)=>a+p[1],0)/n;
        const sxx=pts.reduce((a,p)=>a+(p[0]-mx)*(p[0]-mx),0);
        return sxx ? pts.reduce((a,p)=>a+(p[0]-mx)*(p[1]-my),0)/sxx : null;
    }
    function trendCellHtml(a, dl, step){
        const tr=(a&&!a.offgrid&&Array.isArray(a.trend))?a.trend:[];
        const vals=tr.filter(v=>v!==null&&v!==undefined);
        if(vals.length<2) return '<span class="meta">—</span>';
        let lo=Math.min(...vals), hi=Math.max(...vals);
        if(hi-lo<2){ const m=(hi+lo)/2; lo=m-1; hi=m+1; }
        const N=Math.max(tr.length,2), y=v=>(22-(v-lo)/(hi-lo)*20).toFixed(1);
        const segs=[]; let cur=[];
        tr.forEach((v,j)=>{ if(v===null||v===undefined){ if(cur.length) segs.push(cur); cur=[]; } else cur.push(`${(j/(N-1)*100).toFixed(1)},${y(v)}`); });
        if(cur.length) segs.push(cur);
        const sl=trendSlope(tr, step);
        const txt=sl===null ? '—' : (Math.abs(sl)<0.3 ? T('plugin.mixer.dl_trend_stable','stable')
            : T('plugin.mixer.dl_trend_slope','{v} ms/min').replace('{v}', (sl>0?'+':'−')+fmtMs(Math.abs(sl))));
        const k=a&&a.n?arrKind(a, dl):'ok';
        const dlLine=(dl>=lo&&dl<=hi)?`<line x1="0" x2="100" y1="${y(dl)}" y2="${y(dl)}" class="mx-trend-dl" vector-effect="non-scaling-stroke"></line>`:'';
        const aria=T('plugin.mixer.dl_trend_aria','Arrivée habituelle sur 60 s : {s}').replace('{s}', txt);
        return `<div class="mx-trend-cell"><svg class="mx-trend" viewBox="0 0 100 24" preserveAspectRatio="none" role="img" aria-label="${esc(aria)}">${dlLine}${
            segs.map(sg=>`<polyline points="${sg.join(' ')}" class="mx-arr-${k}" vector-effect="non-scaling-stroke"></polyline>`).join('')}</svg>
            <span class="mx-trend-slope${sl!==null&&Math.abs(sl)>=1?' mx-trend-drift':''}">${esc(txt)}</span></div>`;
    }

    function renderDelays(s){
        const host=$('#mx-view-delays'); if(!host||!s||view!=='delays') return;
        if(!s.slice_mode){
            host.innerHTML=`<p class="meta">${esc(T('plugin.mixer.dl_no_slice',"Les délais et groupes s'appliquent en mode tranche. Ce mélangeur tourne en image entière : il suit l'ancien fonctionnement (entrée de référence)."))}</p>`;
            return;
        }
        if(!s.delays){
            host.innerHTML=`<div class="alert alert-warning">${esc(T('plugin.mixer.dl_stale','Le moteur déployé ne connaît pas les délais : redéployez le conteneur.'))}</div>`;
            return;
        }
        const d=s.delays, groups=d.groups||{}, gnames=Object.keys(groups).sort();
        const max=(s.caps&&s.caps.group_delay_max)||3, nameMax=(s.caps&&s.caps.group_name_max)||32;
        const defD=s.latency_mode==='fastest'?0:1;
        const timing=s.inputs_timing||{}, inputs=s.inputs||[];
        const defLabel=s.latency_mode==='fastest'?T('plugin.mixer.dl_mode_fastest','Au plus rapide'):T('plugin.mixer.dl_mode_fixed','Fixe, 1 image');
        const rows=[], late={}, needMax={};
        const slotMs=1000/(parseInt(s.frame_rate,10)||25), trendStep=(s.caps&&s.caps.arrival_trend_step_s)||2;
        // Décalage amont (0.23.22) : l'entrée est lue `amont` images plus récente que son groupe ;
        // moteur antérieur → pas de colonne. Échéance du graphique = délai réellement LU.
        const upMax=(s.caps&&s.caps.upstream_max)||0, ups=d.upstream||{};
        const upOf=k=>upMax?(parseInt(ups[k],10)||0):0;
        const delayOf=k=>{ const g=(d.inputs||{})[k]||''; return g?groups[g]:defD; };
        const dlOf=k=>(Math.max(0, delayOf(k)-upOf(k))+0.5)*slotMs;
        const sc=arrScale(inputs.map((n,i)=>n?{a:(timing[String(i+1)]||{}).arrival, dl:dlOf(String(i+1))}:null).filter(Boolean), slotMs);
        inputs.forEach((name,i)=>{
            if(!name) return;
            const k=String(i+1), t=timing[k]||{}, g=(d.inputs||{})[k]||'';
            const delay=g?groups[g]:defD, up=upOf(k), needRaw=(t.need===undefined?null:t.need);
            const need=needRaw===null?null:needRaw+up;     // ce que le groupe doit offrir
            const p=prevTiming&&prevTiming[k];
            const df=p?(t.frames-p.frames):0, pct=(p&&df>0)?Math.round(100*(t.late-p.late)/df):null;
            let st, cls;
            if(!t.frames && need===null){ st=T('plugin.mixer.dl_st_wait','en attente de mesure'); cls='ready'; }
            else if(need===null){ st=T('plugin.mixer.dl_st_offgrid','hors grille'); cls='ready'; }
            else if(need>delay && up>delay){ st=T('plugin.mixer.dl_st_upstream','amont non compensé'); cls='warn'; }
            else if(need>delay){ st=T('plugin.mixer.dl_st_late','en retard'); cls='warn'; }
            else { st=T('plugin.mixer.dl_st_ok',"à l'heure"); cls='running'; }
            const key=g||'';
            if(need!==null && (needMax[key]===undefined || need>needMax[key].need)) needMax[key]={need, i, name};
            const opts=[`<option value=""${g?'':' selected'}>${esc(T('plugin.mixer.dl_nogroup','Sans groupe (défaut : {d})').replace('{d}', imgs(defD)))}</option>`]
                .concat(gnames.map(n=>`<option value="${esc(n)}"${g===n?' selected':''}>${esc(n)} (${esc(imgs(groups[n]))})</option>`)).join('');
            rows.push(`<tr>
                <td class="mx-dl-num">#${i+1}</td>
                <td class="mx-dl-src" title="${esc(name)}">${esc(name)}</td>
                <td><select class="ctl-select" data-act="assign" data-input="${i}" aria-label="${esc(T('plugin.mixer.dl_group_of','Groupe de l\'entrée #{i}').replace('{i}', i+1))}">${opts}</select></td>
                ${upMax?`<td><select class="ctl-select" data-act="upstream" data-input="${i}" aria-label="${esc(T('plugin.mixer.dl_upstream_of','Décalage amont de l\'entrée #{i}').replace('{i}', i+1))}">${
                    Array.from({length:upMax+1},(_,n)=>`<option value="${n}"${up===n?' selected':''}>${n}</option>`).join('')}</select></td>`:''}
                <td><span class="ctl-readout"><b>${delay}</b><span>${esc(T('plugin.mixer.dl_unit','img'))}</span></span></td>
                <td${up&&needRaw!==null?` title="${esc(T('plugin.mixer.dl_need_split','mesuré {m} + amont {u}').replace('{m}', needRaw).replace('{u}', up))}"`:''}><span class="ctl-readout"><b>${need===null?'—':need}</b><span>${esc(T('plugin.mixer.dl_unit','img'))}</span></span></td>
                <td class="mx-dl-pct">${pct===null?'—':pct+' %'}</td>
                <td><span class="badge ${cls}">${esc(st)}</span></td>
                <td class="mx-dl-arrcol">${arrCellHtml(t.arrival, dlOf(k), sc)}</td>
                <td class="mx-dl-trendcol">${trendCellHtml(t.arrival, dlOf(k), trendStep)}</td></tr>`);
        });
        prevTiming=JSON.parse(JSON.stringify(timing));
        const delayOpts=v=>Array.from({length:max+1},(_,n)=>`<option value="${n}"${v===n?' selected':''}>${esc(delayLabel(n))}</option>`).join('');
        const groupRows=gnames.map(n=>{
            const nm=needMax[n];
            const prop=(nm && nm.need>groups[n])
                ? `<span class="badge warn">${esc(T('plugin.mixer.dl_needs','#{i} ({src}) demande {d}').replace('{i}', nm.i+1).replace('{src}', nm.name).replace('{d}', imgs(nm.need)))}</span>
                   <button type="button" class="ctl-push ctl-push--small" data-act="propose" data-group="${esc(n)}" data-frames="${Math.min(max, nm.need)}">${esc(T('plugin.mixer.dl_apply_need','Passer à {d}').replace('{d}', imgs(Math.min(max, nm.need))))}</button>`
                : '';
            return `<div class="mx-dl-group">
                <input type="text" class="mx-dl-gname" data-act="rename" data-group="${esc(n)}" value="${esc(n)}" maxlength="${nameMax}" aria-label="${esc(T('plugin.mixer.dl_rename_of','Nom du groupe {g}').replace('{g}', n))}" title="${esc(T('plugin.mixer.dl_rename_tip','Modifier le nom : les entrées du groupe et son délai sont conservés'))}">
                <select class="ctl-select" data-act="gdelay" data-group="${esc(n)}" aria-label="${esc(T('plugin.mixer.dl_delay_of','Délai du groupe {g}').replace('{g}', n))}">${delayOpts(groups[n])}</select>
                ${prop}
                <button type="button" class="ctl-push ctl-push--small ctl-push--danger" data-act="remove" data-group="${esc(n)}">${esc(T('plugin.mixer.dl_remove','Supprimer'))}</button></div>`;
        }).join('');
        const nm0=needMax[''];
        const defWarn=(nm0 && nm0.need>defD)
            ? `<p class="mx-dl-defwarn"><span class="badge warn">${esc(T('plugin.mixer.dl_def_needs','#{i} ({src}) demande {d} : rangez-la dans un groupe, ou passez le délai par défaut à « Fixe, 1 image » (⚙).').replace('{i}', nm0.i+1).replace('{src}', nm0.name).replace('{d}', imgs(nm0.need)))}</span></p>`
            : '';
        const refOpts=[`<option value=""${d.ref_group?'':' selected'}>${esc(T('plugin.mixer.dl_ref_default','Délai par défaut'))}</option>`]
            .concat(gnames.map(n=>`<option value="${esc(n)}"${d.ref_group===n?' selected':''}>${esc(n)}</option>`)).join('');
        host.innerHTML=`
            <div class="mx-dl-head">
                <span class="mx-preset-section-label">${esc(T('plugin.mixer.dl_default','Délai par défaut'))}</span>
                <span class="ctl-readout"><b>${esc(defLabel)}</b></span>
                <span class="meta">${esc(T('plugin.mixer.dl_default_where','se règle dans ⚙'))}</span>
                <label class="mx-dl-ref"><span class="mx-preset-section-label">${esc(T('plugin.mixer.dl_ref','Groupe de référence'))}</span>
                    <select class="ctl-select" data-act="ref">${refOpts}</select></label>
            </div>
            <p class="meta">${esc(T('plugin.mixer.dl_help',"Chaque entrée est lue à l'image « maintenant − son délai ». Les entrées d'un groupe sont calées ensemble ; une entrée sans groupe suit le délai par défaut. Le programme porte le numéro d'image du groupe de référence, qui ne change pas à la commutation. « Demande » est mesuré en continu : une entrée qui demande plus que son délai passe avec sa dernière image."))}</p>
            <p class="meta">${esc(T('plugin.mixer.dl_arr_help',"Arrivée : le point marque l'arrivée habituelle de la 1re tranche dans le créneau de son image (X), la barre va jusqu'au pire cas des 4 dernières secondes, le trait marque l'échéance de son délai. Point avant le trait : l'entrée est attendue ; après : elle passe avec son image précédente."))}</p>
            ${upMax?`<p class="meta">${esc(T('plugin.mixer.dl_upstream_help',"Amont : une source dont le contenu arrive déjà en retard (HF, liaison, traitement extérieur) se recale ici. Elle est lue d'autant plus récente que son groupe, qui doit donc offrir au moins « demande mesurée + amont ». La Demande affichée en tient compte."))}</p>`:''}
            ${defWarn}
            <div class="mx-dl-tablewrap"><table class="mx-dl-table">
                <thead><tr><th>#</th><th>${esc(T('plugin.mixer.dl_col_src','Source'))}</th><th>${esc(T('plugin.mixer.dl_col_group','Groupe'))}</th>${upMax?`<th title="${esc(T('plugin.mixer.dl_col_upstream_tip','Retard du contenu à son arrivée (HF, liaison, traitement extérieur), en images : l\'entrée est lue d\'autant plus récente que son groupe'))}">${esc(T('plugin.mixer.dl_col_upstream','Amont'))}</th>`:''}<th>${esc(T('plugin.mixer.dl_col_delay','Délai'))}</th><th>${esc(T('plugin.mixer.dl_col_need','Demande'))}</th><th>${esc(T('plugin.mixer.dl_col_late','Replis'))}</th><th>${esc(T('plugin.mixer.dl_col_state','État'))}</th><th class="mx-dl-arrcol"><span>${esc(T('plugin.mixer.dl_col_arrival','Arrivée'))}</span>${arrAxisHtml(sc)}</th><th class="mx-dl-trendcol">${esc(T('plugin.mixer.dl_col_trend','Dérive (60 s)'))}</th></tr></thead>
                <tbody>${rows.join('')||`<tr><td colspan="${upMax?10:9}" class="meta">${esc(T('plugin.mixer.dl_none','Aucune entrée câblée.'))}</td></tr>`}</tbody>
            </table></div>
            <div class="mx-dl-groups">
                <span class="mx-preset-section-label">${esc(T('plugin.mixer.dl_groups','Groupes de délai'))}</span>
                ${groupRows||`<p class="meta">${esc(T('plugin.mixer.dl_nogroups','Aucun groupe : toutes les entrées suivent le délai par défaut.'))}</p>`}
                <div class="mx-dl-new">
                    <input type="text" id="mx-dl-newname" maxlength="${nameMax}" placeholder="${esc(T('plugin.mixer.dl_newname','Nom du groupe (Plateau…)'))}">
                    <select class="ctl-select" id="mx-dl-newdelay" aria-label="${esc(T('plugin.mixer.dl_col_delay','Délai'))}">${delayOpts(1)}</select>
                    <button type="button" class="ctl-push ctl-push--small" data-act="create">${esc(T('plugin.mixer.dl_create','Créer le groupe'))}</button>
                </div>
            </div>`;
        host.querySelectorAll('[data-act="assign"]').forEach(el=>el.addEventListener('change',()=>delaysCall({input:parseInt(el.dataset.input,10), group:el.value||null})));
        host.querySelectorAll('[data-act="upstream"]').forEach(el=>el.addEventListener('change',()=>delaysCall({input:parseInt(el.dataset.input,10), upstream:parseInt(el.value,10)})));
        host.querySelectorAll('[data-act="gdelay"]').forEach(el=>el.addEventListener('change',()=>delaysCall({group:el.dataset.group, frames:parseInt(el.value,10)})));
        host.querySelectorAll('[data-act="propose"]').forEach(el=>el.addEventListener('click',()=>delaysCall({group:el.dataset.group, frames:parseInt(el.dataset.frames,10)})));
        host.querySelectorAll('[data-act="rename"]').forEach(el=>{
            const commit=()=>{
                const to=el.value.trim();
                if(to===el.dataset.group) return;
                if(!to){ el.value=el.dataset.group; showError(T('plugin.mixer.dl_name_required','Donnez un nom au groupe.')); return; }
                delaysCall({rename_group:el.dataset.group, to});
            };
            el.addEventListener('change', commit);
            el.addEventListener('keydown', ev=>{
                if(ev.key==='Enter'){ ev.preventDefault(); el.blur(); }
                else if(ev.key==='Escape'){ el.value=el.dataset.group; el.blur(); }
            });
        });
        host.querySelectorAll('[data-act="remove"]').forEach(el=>el.addEventListener('click',()=>delaysCall({remove_group:el.dataset.group})));
        const ref=host.querySelector('[data-act="ref"]'); if(ref) ref.addEventListener('change',()=>delaysCall({ref_group:ref.value||null}));
        const cr=host.querySelector('[data-act="create"]');
        if(cr) cr.addEventListener('click',()=>{
            const nm=(($('#mx-dl-newname')||{}).value||'').trim(), fr=parseInt(($('#mx-dl-newdelay')||{}).value,10);
            if(!nm){ showError(T('plugin.mixer.dl_name_required','Donnez un nom au groupe.')); return; }
            delaysCall({group:nm, frames:fr});
        });
    }

    async function refreshAtemChip(){
        const chip=$('#mx-atem-chip'); if(!chip) return;
        try {
            const r=await fetch('/api/atem/sessions'); if(!r.ok){chip.textContent=''; return;}
            const data=await r.json();
            const mine=(data.panels||[]).filter(p=>p.connected&&p.assigned_vmid===VMID);
            if(!mine.length){chip.innerHTML=''; return;}
            // Un pupitre physique n'a que les boutons de bus de son modèle : la topologie annonce
            // bien les N sources, mais au-delà de ses boutons il ne peut PAS les adresser. On le dit
            // plutôt que de laisser croire que les 20 entrées sont au pupitre.
            const n=(state&&state.n_inputs)||0;
            const tr=(k,fb)=>{const v=window.t?window.t(k):''; return (v&&v!==k)?v:fb;};
            const warn=n>8
                ? ` <span class="mx-atem-warn">${esc(tr('js.mixer.atem_limit',
                    "· n'adresse que les entrées couvertes par ses boutons de bus (8 sur la plupart des modèles)"))}</span>`
                : '';
            chip.innerHTML=`<span style="color:var(--status-running-fg)">● Pupitre${mine.length>1?'s':''} ATEM :</span> ${mine.map(p=>esc(p.label||p.ip)).join(', ')}${warn}`;
        } catch(e){chip.textContent='';}
    }

    function updateLive(s){
        if(view==='delays') renderDelays(s);
        const bar=$('#mx-state-bar'); if(bar) bar.textContent=`BGD A = ${srcName(s.pgm)} · BGD B = ${srcName(s.pvw)}${s.transition?T('plugin.mixer.transition_running',' · transition en cours'):''}`;
        const fresh=keyersFromState(s), freshD=Array.isArray(s.dsks)?s.dsks.map(layerOf):[];
        const freshL=fresh.concat(freshD);
        // n_keyers / n_dsk changé (redéployé) ou type / page d'une couche changé ailleurs (macro, pupitre,
        // autre poste) : la ligne compacte, les rangées et le panneau en dépendent → on refait la page.
        if(fresh.length!==keyers.length || freshD.length!==dsks.length || Array.isArray(s.dsks)!==dskEngine
           || freshL.map(k=>k.type+'|'+(k.url||'')).join(',')!==lastTypes){ renderEditor(s); return; }
        if(dveBusy()) dveKeepLocal(freshL);     // un geste de CE poste en cours : sa géométrie ne saute pas
        keyers=fresh; dsks=freshD; layers=keyers.concat(dsks); keyer=keyers[0]||defaultKeyer(); keyerRefreshActiveUi(); keyerStripRefresh();
        // Automatique selon la source (0.23.78) changé ailleurs (macro, autre poste) : puce et ⚙ suivent.
        if(kfSig()!==kfSigLast){ kfSigLast=kfSig(); renderEditor(s); return; }
        dveDraw(); dveKnobsSync();               // surface et rotatifs suivent l'état (macro, pupitre, autre poste)
        webStatusRefresh();
        busRefresh(s);
        const pr=JSON.stringify(s.keyer_presets||null);
        if(pr!==lastPresets){ lastPresets=pr; renderSideKeyer(); }
        // Sorties changées ailleurs (macro, autre poste, redéploiement) : la rubrique Sorties suit.
        if(JSON.stringify([s.outputs||null, s.pvw_base===undefined?0:s.pvw_base])!==lastOutputs){ outputsFromState(s); outputsRender(); }
        // Liens et tables (0.23.77) changés ailleurs (macro, autre poste) : rubrique et puces LIEN suivent.
        if(lkSig(s)!==lkSigLast){ linksFromState(s); linksRender(); linkChipsRender(); }
        if(autoSigLast&&autoSig()!==autoSigLast) autoRender();       // a rule changed elsewhere (another M/E, a macro)
        if(s.next_targets){ targets=targetsFromState(s.next_targets); targetsApplyToUi(); }
        dskEnabled=!!s.overlay_enabled; dskRefreshUi(); tbarSyncWithState(s);
    }
    function $$(sel){ return EL?EL.querySelector(sel):null; }

    // ─── Tally ────────────────────────────────────────────────────────────
    async function tallyCharger(){
        // Deux sources, toutes deux côté ORCHESTRATEUR : ce qui est enregistré pour ce
        // conteneur, et la liste des niveaux du site. Chargées une fois, gardées ensuite —
        // `renderEditor` peut rejouer, elles ne rebougeront pas sous les doigts.
        // 0.23.81 (ticket custom-9da1bf88c4): the cache belongs to ONE mixer — `mount` empties it, and a
        // reply that comes back once another mixer is on screen is dropped, never shown there.
        try {
            if (tallyCfg === null) {
                const v = VMID;
                const r = await fetch(`/api/containers/${v}/plugin_config`);
                if (r.ok){ const p = (await r.json()).params || {}; if (v === VMID && tallyCfg === null) tallyCfg = p; }
            }
            if (tallyNiveaux === null) {
                const r = await fetch('/api/tally/levels');
                if (r.ok) tallyNiveaux = (await r.json()).map(
                    n => ({value: n.uuid, label: `${n.num} — ${n.nom}`}));
            }
        } catch(e){ /* page utilisable sans : les réglages restent simplement vides */ }
    }

    function tallyListe(v){
        if (Array.isArray(v)) return v.filter(Boolean).map(String);
        return (v === null || v === undefined || v === '' || v === 0) ? [] : [String(v)];
    }

    async function tallyMonter(){
        const v = VMID;
        await tallyCharger();
        if (v !== VMID) return;                          // another mixer is on screen now (0.23.81)
        if (!EL || !$('#mx-tally-levels')) return;      // la page a été refaite entre-temps
        const c = tallyCfg || {};
        const em = $$('#mx-tally-emit'), fo = $$('#mx-tally-force');
        // `tally_emit` est faux par défaut, `tally_force` VRAI : ne pas confondre « absent »
        // et « décoché », sinon l'écran contredit ce que fait le service TSL.
        if (em && !tallyEnVol.has('tally_emit'))  em.checked = !!c.tally_emit;
        if (fo && !tallyEnVol.has('tally_force')) fo.checked = (c.tally_force !== false);
        tallyMapRefresh();
        tallyVisibilite();
        const hote = $$('#mx-tally-levels');
        if (!hote || !window.MXLControls || tallyEnVol.has('tally_level_base')) return;
        tallyCtl = window.MXLControls.chooseList(hote, {
            options: tallyNiveaux || [],
            valeurs: tallyListe(c.tally_level_base),
            vide:    T('plugin.mixer.tally_vide',   '— ceux de la production —'),
            ajouter: T('plugin.mixer.tally_ajout',  '+ Ajouter un niveau…'),
            tout:    T('plugin.mixer.tally_tout',   'tous les niveaux sont choisis'),
            retirer: T('plugin.mixer.tally_retirer','Retirer'),
            onChange: v => tallySet('tally_level_base', v),
        });
    }

    function tallyVisibilite(){
        // Rien n'est émis si la case maîtresse est décochée : on masque plutôt que de laisser
        // deux réglages sans effet à l'écran.
        const on = !!(tallyCfg && tallyCfg.tally_emit);
        const r = $$('#mx-tally-force-row'), f = $$('#mx-tally-lv-field'), mp = $$('#mx-tally-map-field');
        if (r) r.hidden = !on;
        if (f) f.hidden = !on;
        if (mp) mp.hidden = !on;
    }

    // Couleur du tally PAR BUS (28/10, l'utilisateur : « un mélangeur qui alimente un écran : son
    // PGM en vert, rien sur son PVW ») — matrice bus × couleur, comme celle des sorties. Une ligne
    // par bus (un bus de plus = une entrée), au plus un point allumé par ligne ; aucun = « n'émet
    // rien ». Clés lues par l'orchestrateur (app/tally.py, COULEURS_BUS), à chaud.
    const MX_TALLY_BUSES=[{bus:'pgm', label:'PGM', key:'tally_pgm_color', def:'red',
                           sub:['plugin.mixer.tally_bus_pgm',"sources à l'image"]},
                          {bus:'pvw', label:'PVW', key:'tally_pvw_color', def:'green',
                           sub:['plugin.mixer.tally_bus_pvw','ce que montre le PVW']}];
    const MX_TALLY_COLORS=[{v:'red',   label:['plugin.mixer.tally_red','Rouge'], tone:'var(--status-stopped-fg)'},
                           {v:'green', label:['plugin.mixer.tally_green','Vert'], tone:'var(--status-running-fg)'}];
    function tallyBusColor(b){ const v=(tallyCfg||{})[b.key]; return ['red','green','off'].includes(v)?v:b.def; }
    function tallyMapHtml(){
        const th=MX_TALLY_COLORS.map(c=>`<th scope="col">${esc(T(...c.label))}</th>`).join('');
        const rows=MX_TALLY_BUSES.map(b=>`<tr><th scope="row"><span class="mx-xp-k">${esc(b.label)}</span><span class="mx-xp-sub">${esc(T(...b.sub))}</span></th>${
            MX_TALLY_COLORS.map(c=>`<td><button type="button" role="switch" class="ctl-push ctl-push--led ctl-push--small mx-xp" style="--ctl-tone:${c.tone}"
                data-tmap="${b.bus}" data-col="${c.v}" aria-pressed="${tallyBusColor(b)===c.v?'true':'false'}"
                aria-label="${esc(b.label+' → '+T(...c.label))}" onclick="__mx.tallyMap('${b.bus}','${c.v}')"><span class="ctl-led"></span></button></td>`).join('')}</tr>`).join('');
        return `<table class="mx-xp-table mx-tally-map"><thead><tr><th scope="col">${esc(T('plugin.mixer.tally_bus','Bus'))}</th>${th}</tr></thead><tbody>${rows}</tbody></table>`;
    }
    function tallyMapRefresh(){
        MX_TALLY_BUSES.forEach(b=>{ if(tallyEnVol.has(b.key)) return; const cur=tallyBusColor(b);
            MX_TALLY_COLORS.forEach(c=>{ const el=$$(`[data-tmap="${b.bus}"][data-col="${c.v}"]`); if(el) el.setAttribute('aria-pressed', cur===c.v?'true':'false'); }); });
    }
    function tallyMap(bus, col){
        const b=MX_TALLY_BUSES.find(x=>x.bus===bus); if(!b) return;
        const v = tallyBusColor(b)===col ? 'off' : col;      // rappuyer sur le point allumé l'éteint
        if (tallyCfg) tallyCfg[b.key]=v; else tallyCfg={[b.key]:v};
        MX_TALLY_COLORS.forEach(c=>{ const el=$$(`[data-tmap="${bus}"][data-col="${c.v}"]`); if(el) el.setAttribute('aria-pressed', v===c.v?'true':'false'); });
        tallySet(b.key, v);
    }

    function tallySet(cle, valeur){
        if (tallyCfg) tallyCfg[cle] = valeur;
        tallyVisibilite();
        tallyEnVol.add(cle);              // dès le PREMIER geste : plus rien ne redessine
        clearTimeout(tallyTimers[cle]);
        // Une liste s'édite par gestes SUCCESSIFS. Sans regroupement, trois niveaux choisis
        // coup sur coup partiraient en trois requêtes concurrentes.
        // 0.23.81: the target is the mixer on screen NOW, captured — a write never lands on the next one.
        const v = VMID;
        tallyPending[cle] = {valeur, vmid: v};
        tallyTimers[cle] = setTimeout(() => { delete tallyTimers[cle]; delete tallyPending[cle]; tallyPoster(cle, valeur, 6, v); }, 400);
    }

    async function tallyPoster(cle, valeur, reste, vmid){
        const mine = () => vmid === VMID;                // still the mixer on screen?
        try {
            const r = await fetch(`/api/containers/${vmid}/plugin_config`, {
                method:'POST', headers:{'Content-Type':'application/json'},
                body: JSON.stringify({params:{[cle]: valeur}}),
            });
            // 409 = un déploiement occupe la place. Ces trois clés n'en déclenchent aucun,
            // mais un autre réglage de la page peut en avoir un en vol : on réessaie.
            if (r.status === 409 && reste > 0){ setTimeout(() => tallyPoster(cle, valeur, reste-1, vmid), 700); return; }
            if (!r.ok){
                TOAST(T('plugin.mixer.tally_echec','Échec : HTTP {c}').replace('{c}', r.status));
                if (!mine()) return;      // another mixer is on screen: its state is not ours to touch
                tallyCfg = null;          // l'écran doit remontrer ce qui est VRAIMENT enregistré
                tallyEnVol.delete(cle);
                tallyMonter();
                return;
            }
            TOAST(T('plugin.mixer.tally_ok','Réglage appliqué'));
            if (mine()) tallyEnVol.delete(cle);
        } catch(e){
            TOAST(T('plugin.mixer.tally_echec','Échec : HTTP {c}').replace('{c}', e.message));
            if (mine()) tallyEnVol.delete(cle);
        }
    }

    function keyerRefreshActiveUi(){ const btn=$('#mx-keyer-toggle-btn'); if(btn) btn.setAttribute('aria-pressed',keyer.active?'true':'false'); }
    function dskRefreshUi(){ const btn=$('#mx-dsk-toggle-btn'); if(btn) btn.setAttribute('aria-pressed',dskEnabled?'true':'false'); }

    function applyState(s, fullRebuild){
        // Plusieurs M/E (0.23.76) : le /state brut est gardé (bancs, onglets, boucles) ; la page vit
        // sur la vue du M/E du pupitre. Nombre de M/E changé (redéploiement) : page refaite.
        meRaw=s;
        const nm=Math.max(1,(s&&s.n_mes)|0||1);
        if(nm!==nMes){ nMes=nm; fullRebuild=true; }
        if(meCur>nMes) meCur=1;
        if(view==='settings'&&!setSaved) setEnter();      // opened straight on the « Réglages » tab
        s=meView(s,meCur);
        state=s;
        if(fullRebuild||!$('.mx-bus-row')) renderEditor(state);
        else if(!userIsEditing()){ updateLive(state); presetSync(state); compLibSync(state); meBanksRender(); setNavSync(); }
        refreshAtemChip();
        setupDecorate();
        syncDecorate(s);
        if(wizApi&&wizApi.live){ try{ wizApi.live(meRaw||s); }catch(_){} }     // l'assistant voit tous les M/E
    }
    // ─── État POUSSÉ (moteur ≥ 0.23.28) ─────────────────────────────────────────────────────
    // Le moteur pousse son /state à chaque changement sur GET /events (text/event-stream, relayé
    // par l'orchestrateur) : une commutation au pupitre ATEM apparaît ici aussitôt, au lieu
    // d'attendre l'interrogation de 2 s. L'interrogation CONTINUE (elle rafraîchit les mesures
    // d'arrivée, que le flux ne pousse pas) et prend le relais si le flux manque : moteur plus
    // ancien (404 → on n'insiste pas), ou flux coupé (nouvel essai dans 3 s).
    async function eventsStart(){
        if(VMID==null||!EL||eventsAbort) return;
        if(typeof AbortController!=='function'||typeof TextDecoder!=='function') return;   // interrogation seule
        const ctl=new AbortController(); eventsAbort=ctl;
        const vm=VMID;
        let retry=true;
        try {
            const r=await fetch(`/api/containers/${vm}/plugin/events`,{signal:ctl.signal,cache:'no-store'});
            if(!r.ok||!r.body){ if(r.status===404) retry=false; return; }
            const rd=r.body.getReader(), dec=new TextDecoder();
            let buf='';
            for(;;){
                const {value,done}=await rd.read();
                if(done) break;
                buf+=dec.decode(value,{stream:true});
                let i;
                while((i=buf.indexOf('\n\n'))>=0){
                    const ev=buf.slice(0,i); buf=buf.slice(i+2);
                    const data=ev.split('\n').filter(l=>l.startsWith('data: ')).map(l=>l.slice(6)).join('\n');
                    if(!data||VMID!==vm||!EL) continue;
                    try { applyState(JSON.parse(data), false); } catch(_){}
                }
            }
        } catch(_){ /* coupure ou abandon : l'interrogation continue */ }
        finally {
            if(eventsAbort===ctl) eventsAbort=null;
            if(retry&&!ctl.signal.aborted&&VMID===vm&&EL) eventsRetry=setTimeout(()=>{eventsRetry=null; eventsStart();},3000);
        }
    }
    function eventsStop(){
        if(eventsRetry){ clearTimeout(eventsRetry); eventsRetry=null; }
        if(eventsAbort){ const c=eventsAbort; eventsAbort=null; try{ c.abort(); }catch(_){} }
    }
    async function fetchState({fullRebuild=false}={}){
        if(VMID==null||!EL) return;
        try {
            const r=await fetch(`/api/containers/${VMID}/plugin/state`); if(!r.ok) throw new Error('HTTP '+r.status);
            applyState(await r.json(), fullRebuild);
        } catch(e){ if(EL){ EL.innerHTML=`<div style="color:var(--status-stopped-fg)">${esc(T('plugin.mixer.error','Erreur : {msg}').replace('{msg}', e.message))}</div>`; setupDecorate(); } }
    }

    // ─── Assistant de configuration (0.23.56) ─────────────────────────────────────────────────
    const canDo = (p) => typeof window.hasPerm === 'function' && !!window.hasPerm(p);
    const laterKey = () => 'mx-setup-later:' + (SCOPE || ('vmid' + VMID));
    async function setupRead(){
        if(VMID==null) return false;
        try{
            const r=await fetch(`/api/containers/${VMID}/config`,{cache:'no-store'});
            if(!r.ok) return false;
            const c=await r.json();
            const dc=(typeof c.deploy_config==='string')?JSON.parse(c.deploy_config||'{}'):(c.deploy_config||{});
            setupParams=(dc&&dc.params)||{}; setupHost=c.hostname||setupParams.hostname||'';
            const v=setupParams.setup_pending;
            setupPending=(v===true||v===1||v==='1'||v==='true');
            return true;
        }catch(_){ return false; }
    }
    // Première ouverture : l'assistant (droit de déployer), sinon « en attente de configuration ».
    async function setupCheck(){
        if(!(await setupRead())) return;
        if(!setupPending){ setupDecorate(); return; }
        let later=false; try{ later=sessionStorage.getItem(laterKey())==='1'; }catch(_){}
        if(canDo('containers.deploy') && !later) wizOpen(true);
        else setupDecorate();
    }
    // Racine de l'assistant et bandeau : remis en tête après chaque reconstruction de la page.
    function setupDecorate(){
        if(!EL) return;
        if(wizRoot){ if(wizRoot.parentNode!==EL) EL.prepend(wizRoot); EL.classList.add('mx-wiz-on'); }
        else EL.classList.remove('mx-wiz-on');
        const want=setupPending && !wizRoot;
        if(!want){ if(setupBanner&&setupBanner.parentNode) setupBanner.remove(); setupBanner=null; return; }
        if(!setupBanner){
            setupBanner=document.createElement('div');
            setupBanner.className='mx-setup-banner';
            setupBanner.setAttribute('role','status');
        }
        setupBanner.innerHTML=canDo('containers.deploy')
            ? `<span><b>${esc(T('plugin.mixer.wiz.banner_t','{h} n\'est pas configuré').replace('{h}',setupHost||('#'+VMID)))}</b> — ${esc(T('plugin.mixer.wiz.banner_x','il tourne avec les valeurs par défaut.'))}</span>
               <button type="button" class="ctl-push ctl-push--ok ctl-push--led" onclick="__mx.wizOpen()"><span class="ctl-led"></span>${esc(T('plugin.mixer.wiz.configure_now','Configurer maintenant'))}</button>`
            : `<span><b>${esc(T('plugin.mixer.wiz.waiting_t','Mélangeur en attente de configuration'))}</b> — ${esc(T('plugin.mixer.wiz.waiting_x','{h} n\'est pas encore configuré. Un utilisateur qui a le droit de déployer le prépare à sa première ouverture.').replace('{h}',setupHost||('#'+VMID)))}</span>`;
        setupBanner.classList.toggle('mx-setup-waiting', !canDo('containers.deploy'));
        if(setupBanner.parentNode!==EL) EL.prepend(setupBanner);
    }
    function wizLoad(){
        if(window.MXLMixerWizard) return Promise.resolve();
        if(wizLoadP) return wizLoadP;
        const v=(setupParams&&setupParams.plugin_version)||'';
        wizLoadP=new Promise(res=>{
            const sc=document.createElement('script');
            sc.src=`/api/plugins/mixer/ui/wizard_js?vmid=${VMID}`+(v?`&v=${encodeURIComponent(v)}`:'');
            sc.onload=()=>res(); sc.onerror=()=>{ wizLoadP=null; res(); };
            document.head.appendChild(sc);
        });
        return wizLoadP;
    }
    async function wizOpen(first){
        if(VMID==null||!EL||wizRoot) return;
        if(!canDo('containers.deploy')) return;
        await setupRead();
        await wizLoad();
        if(!window.MXLMixerWizard||!EL){ showError(T('plugin.mixer.wiz.load_err','Assistant indisponible.')); return; }
        wizRoot=document.createElement('div'); wizRoot.className='mxw-root';
        setupDecorate();
        wizApi=window.MXLMixerWizard.open(wizRoot,{vmid:VMID, hostname:setupHost||('mixer'+VMID), T, state:meRaw||state, params:setupParams||{},
            first:first===undefined?setupPending:!!first, canSettings:canDo('settings.edit'), onClose:wizClosed});
    }
    function wizClosed(kind, info){
        wizApi=null;
        if(wizRoot&&wizRoot.parentNode) wizRoot.remove();
        wizRoot=null;
        if(kind==='later'){ try{ sessionStorage.setItem(laterKey(),'1'); }catch(_){} }
        if(kind==='applied'){
            setupPending=false;
            TOAST(info&&info.restart?T('plugin.mixer.wiz.applied_restart','Configuration appliquée — le mélangeur redémarre.')
                :T('plugin.mixer.wiz.applied_hot','Configuration appliquée, sans coupure.'),'info');
            if(info&&info.errors&&info.errors.length) showError(T('plugin.mixer.wiz.partial','Appliqué, sauf : ')+info.errors.join(' ; '));
        }
        setupDecorate();
        if(kind==='delays'){ if(view==='settings') setLeave(); view='delays'; }     // « Régler les groupes » : la page s'ouvre sur Entrées & délais
        fetchState({fullRebuild:true});
    }
    // ─── Sources non synchrones (0.23.57) ─────────────────────────────────────────────────────
    // Retour de Cyril (30/10) : « il faut être alerté dessus pour savoir que ça existe et que ça se
    // règle ». Le moteur signale dans /state.unsync_inputs les entrées SANS groupe en retard sur le
    // délai par défaut (hystérésis côté moteur : la liste ne change qu'à une transition). Bandeau en
    // tête de la vue d'exploitation, avec le chemin vers l'onglet Entrées & délais ; l'onglet a déjà
    // son propre avertissement, le bandeau s'y efface.
    let syncBanner=null;
    function syncDecorate(s){
        if(!EL) return;
        const us=(s&&Array.isArray(s.unsync_inputs))?s.unsync_inputs:[];
        if(!us.length||view==='delays'){ if(syncBanner&&syncBanner.parentNode) syncBanner.remove(); syncBanner=null; return; }
        if(!syncBanner){ syncBanner=document.createElement('div'); syncBanner.className='mx-sync-banner'; syncBanner.setAttribute('role','status'); }
        const names=(s.inputs||[]);
        const list=us.map(n=>'#'+n+(names[n-1]?' ('+names[n-1]+')':'')).join(', ');
        const html=`<span><b>${esc(T('plugin.mixer.sync_banner_t','Sources non synchrones ?'))}</b> — ${esc(T('plugin.mixer.sync_banner_x','{i} arrive(nt) après le délai par défaut et passe(nt) avec l\'image précédente. Rangez-les dans un groupe de délai.').replace('{i}',list))}</span>
            <button type="button" class="ctl-push ctl-push--warn" onclick="__mx.setView('delays')">${esc(T('plugin.mixer.sync_banner_go','Entrées & délais'))}</button>`;
        const key=list+'|'+(window.__lang||'');
        if(syncBanner.dataset.k!==key){ syncBanner.innerHTML=html; syncBanner.dataset.k=key; }   // pas de réécriture à chaque /state (geste en cours)
        const anchor=setupBanner&&setupBanner.parentNode===EL?setupBanner.nextSibling:EL.firstChild;
        if(syncBanner.parentNode!==EL) EL.insertBefore(syncBanner, anchor||null);
    }

    // ⚙ du shell (plugin_section) : actions propres à CE mélangeur, en tête du panneau.
    function settingsActions(inst){
        if(!canDo('containers.deploy')||(inst&&inst.vmid!==VMID)) return [];
        return [{label:T('plugin.mixer.wiz.gear','Assistant de configuration'), run:()=>wizOpen()}];
    }

    // ─── T-Bar ────────────────────────────────────────────
    function tbarRunDissolve(durationMs){ if(!tbarCtl) return; if(durationMs<=0){ tbarCtl.set(1); return; } tbarCtl.animateTo(1,durationMs); }
    function tbarSyncWithState(s){
        const cur=s.transition||null, wasIn=!!lastTransition, justEnded=wasIn&&!cur;
        // s.pgm!==s.pvw évite le faux-positif quand PGM==PVW (même source sur les 2 bus) :
        // sinon s.pgm===lastPvw && s.pvw===lastPgm sont trivialement vrais à chaque poll →
        // la T-bar oscille toute seule sans qu'aucun vrai swap n'ait eu lieu.
        const swapped=!cur&&!wasIn&&lastPgm!=null&&lastPvw!=null&&s.pgm===lastPvw&&s.pvw===lastPgm&&s.pgm!==s.pvw;
        const T_=tbarCtl, dragging=!!(T_&&T_.isDragging());
        if(T_&&cur&&!wasIn&&!T_.isAnimating()&&!dragging){ const serverStart=(cur.start||0)*1000, elapsed=Math.max(0,Date.now()-serverStart), remaining=Math.max(0,cur.duration_ms-elapsed); T_.set(Math.min(1,elapsed/cur.duration_ms)); if(remaining>0) T_.animateTo(1,remaining); else T_.set(1); }
        // Fin de transition (ou échange PGM/PVW par CUT) : la butée change ; la poignée, restée où elle
        // était, rejoint la nouvelle butée (avancement 0).
        if(T_&&(justEnded||swapped)&&!dragging){ T_.setRest(T_.getRest()===0?1:0); T_.get()>0.01?T_.animateTo(0,220,t=>1-Math.pow(1-t,4)):T_.set(0); }
        lastPgm=s.pgm; lastPvw=s.pvw; lastTransition=cur;
    }

    function sendMix(alpha){ if(VMID==null) return; mixLatestAlpha=alpha; if(mixSendPending) return; mixSendPending=true; requestAnimationFrame(()=>{ const a=mixLatestAlpha; mixSendPending=false; fetch(`/api/containers/${VMID}/plugin/mix`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(meBody('mix',{alpha:a}))}).catch(()=>{}); }); }

    // ─── Preset / targets ─────────────────────────────────
    // Motif et sens (bloc transition) et douceur (panneau) n'ont de sens qu'en Wipe : sinon masqués.
    function wipeVisibility(mode){
        const h=$('#mx-wipe-hint');
        $all('.mx-wipe-controls').forEach(c=>{ if(mode==='wipe') c.removeAttribute('hidden'); else c.setAttribute('hidden',''); });
        if(h) h.hidden = mode==='wipe';
    }
    function presetApplyToUi(){
        targetsApplyToUi();
        $all('[data-mode]').forEach(b=>{const a=b.dataset.mode===preset.mode; b.classList.toggle('active',a); b.setAttribute('aria-checked',a?'true':'false');});
        wipeVisibility(preset.mode);
        wipeIconsLight();
        $all('#mx-dirmodes, [data-set-dirmodes]').forEach(dm=>{ dm.innerHTML=dirModesHtml(preset.wipe.reverse,preset.wipe.alternate,m=>`data-dirmode="${m}" onclick="__mx.dirModeSet('${m}')"`); });
        Object.keys(wipeKnobs).forEach(f=>{ try{ wipeKnobs[f].set(preset.wipe[f]); }catch(_){} });
        const sy=$('#mx-wipe-sym'); if(sy) sy.setAttribute('aria-pressed',preset.wipe.symmetry?'true':'false');
        const bc=$('#mx-wipe-bcolor'); if(bc&&!userIsEditing()) bc.value=String(preset.wipe.border_color||'#ffffff').toLowerCase();
    }
    function targetOn(key){ return key==='bgd' ? !!targets.bgd : !!targets.keyers[parseInt(key.slice(1),10)]; }
    function targetsApplyToUi(){ $all('[data-target]').forEach(btn=>{const a=targetOn(btn.dataset.target); btn.classList.toggle('active',a); btn.setAttribute('aria-pressed',a?'true':'false');}); }
    function wipeIconsLight(){
        const w=preset.wipe;
        $all('.ctl-shape[data-direction]').forEach(b=>{const a=!preset.composite&&shapeOn(b.dataset.direction,w.direction,w.angle); b.setAttribute('aria-checked',a?'true':'false');});
        const ch=$('#mx-comp-chip');
        if(ch){ ch.hidden=!preset.composite; ch.setAttribute('aria-pressed',preset.composite?'true':'false');
                const lb=ch.querySelector('[data-chip-name]'); if(lb) lb.textContent=T('plugin.mixer.comp_chip','Composé : {name}').replace('{name}',preset.composite||''); }
    }
    async function presetChange(){
        // Réglage COMPLET (0.23.44) : un champ omis garderait sa valeur, mais un ancien nom envoyé seul
        // remettrait l'angle à sa valeur prédéfinie.
        const w=preset.wipe, wipe={};
        Object.keys(WIPE_DEF).forEach(f=>{ wipe[f]=(w[f]!=null)?w[f]:WIPE_DEF[f]; });
        wipe.softness=Math.max(0,Math.min(1,wipe.softness)); wipe.reverse=!!wipe.reverse; wipe.alternate=!!wipe.alternate; wipe.symmetry=!!wipe.symmetry;
        // Volet composé (0.23.47) : renvoyé tel quel — la forme envoyée dans `wipe` l'effacerait sinon.
        const payload={mode:preset.mode||'dissolve', wipe, composite:preset.composite||null};
        if(VMID==null) return;
        try{const r=await fetch(`/api/containers/${VMID}/plugin/preset`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(meBody('preset',payload))}); if(!r.ok) throw new Error('HTTP '+r.status); clearError();}
        catch(e){showError("Preset : "+e.message);}
    }
    function targetToggle(key){
        if(key==='bgd') targets.bgd=!targets.bgd;
        else { const n=parseInt(key.slice(1),10); targets.keyers[n]=!targets.keyers[n]; }
        if(!targets.bgd&&!targets.keyers.some(Boolean)) targets.bgd=true;
        targetsApplyToUi(); if(VMID==null) return;
        // `keyer` (keyer 1) en plus de `keyers` : un moteur d'avant 0.23.14 ne lit que lui.
        fetch(`/api/containers/${VMID}/plugin/targets`,{method:'POST',headers:{'Content-Type':'application/json'},
            body:JSON.stringify(meBody('targets',{bgd:targets.bgd, keyer:!!targets.keyers[0], keyers:targets.keyers}))}).catch(()=>{});
    }
    function modeIconClick(mode){ preset.mode=mode; $all('[data-mode]').forEach(b=>{const a=b.dataset.mode===mode; b.classList.toggle('active',a); b.setAttribute('aria-checked',a?'true':'false');}); wipeVisibility(mode); presetChange(); }
    function wipeIconClick(dir){
        preset.composite=null;      // une forme choisie remplace le volet composé
        if(dir in MX_LEGACY_ANGLES){ preset.wipe.direction='linear'; preset.wipe.angle=MX_LEGACY_ANGLES[dir]; }
        else preset.wipe.direction=dir;
        presetApplyToUi(); presetChange();
    }
    function presetFromState(p){
        const w=p.wipe||{}, out={};
        Object.keys(WIPE_DEF).forEach(f=>{ out[f]=(w[f]!=null)?w[f]:WIPE_DEF[f]; });
        // Moteur d'avant 0.23.44 : un ancien nom sans angle → linéaire à son angle.
        if(out.direction in MX_LEGACY_ANGLES){ out.angle=MX_LEGACY_ANGLES[out.direction]; out.direction='linear'; }
        out.reverse=!!out.reverse; out.alternate=!!out.alternate; out.symmetry=!!out.symmetry;
        return {mode:p.mode||'dissolve', wipe:out, composite:p.composite||null};
    }
    // Le moteur retourne le sens en N/R à la fin d'un volet : l'interface le relit à chaque état.
    // 0.23.44 : tout le réglage du volet est relu (macro, pupitre, autre poste), sauf pendant un geste
    // sur un rotatif de ce poste (et 1,5 s après) — sinon le rotatif sauterait sous le doigt.
    function presetSync(s){
        if(!s||!s.preset||!s.preset.wipe) return;
        const nw=presetFromState(s.preset);
        if(Date.now()<wipeEditUntil){
            if(nw.wipe.reverse===preset.wipe.reverse&&nw.wipe.alternate===preset.wipe.alternate) return;
            preset.wipe.reverse=nw.wipe.reverse; preset.wipe.alternate=nw.wipe.alternate; presetApplyToUi(); return;
        }
        if(JSON.stringify(nw)!==JSON.stringify(preset)){ preset=nw; presetApplyToUi(); }
    }
    function dirModeSet(m){
        if(m==='norm'){ preset.wipe.reverse=false; preset.wipe.alternate=false; }
        else if(m==='rev'){ preset.wipe.reverse=true; preset.wipe.alternate=false; }
        else preset.wipe.alternate=true;          // N/R : part du sens courant
        presetApplyToUi(); presetChange();
    }
    function reverseToggle(){ preset.wipe.reverse=!preset.wipe.reverse; preset.wipe.alternate=false; presetApplyToUi(); presetChange(); }

    // ─── Knobs Keyer ──────────────────────────────────────
    function keyerFmtField(f,v){
        if(f==='border_width') return Math.round(v)+'px';
        if(f==='auto_ms') return fmtDur(v);
        if(['left','right','top','bottom','clip','auto_soft','chroma_tol','chroma_soft','chroma_spill','pattern_size','pattern_soft',
            'pattern_border_soft_in','pattern_border_soft_out'].includes(f)) return Math.round(v*100)+'%';
        if(f==='pattern_border') return Math.round(v*1000)/10+'%';
        if(f==='pattern_angle') return Math.round(v)+'°';
        if(f==='pattern_repeat') return String(Math.round(v));
        if(f==='gain') return v.toFixed(1);
        return v.toFixed(2);
    }
    // Rotatifs des keyers montés (0.23.65) : {c, el, i, g, f}. Remontés à chaque rendu du panneau.
    let keyerKnobs=[];
    function kSrc(i,g){ const k=layers[i]; return k?(g==='mask'?k.mask:k):null; }
    function keyerKnobsMount(root){
        keyerKnobs.forEach(x=>{ try{ x.c.destroy(); }catch(_){} }); keyerKnobs=[];
        const r=root||EL; if(!r||!window.BobiControls) return;
        r.querySelectorAll('.mx-kknob[data-knob]').forEach(el=>{
            const d=el.dataset, i=parseInt(d.k||'0',10), g=d.group||'transform', f=d.knob, src=kSrc(i,g); if(!src) return;
            const min=parseFloat(d.min), max=parseFloat(d.max), step=parseFloat(d.step), def=parseFloat(d.default);
            const c=window.BobiControls.create('knob', el, {label:d.label, min, max, step, default:def,
                value:(src[f]!=null?src[f]:def), format:v=>keyerFmtField(f,v), integer:step>=1});
            // Pendant le geste : valeur locale (la surface DVE suit) ; au relâcher / cran / défaut : envoi.
            const put=v=>{ const o=kSrc(i,g); if(!o) return false; o[f]=v; if(g==='transform') dveDraw(); return true; };
            c.on('input', v=>{ put(v); });
            c.on('change', v=>{ if(put(v)) keyerKnobCommit(i,g); });
            keyerKnobs.push({c, el, i, g, f});
        });
    }
    function keyerKnobDragging(){ return keyerKnobs.some(x=>x.el.classList&&x.el.classList.contains('ctl-dragging')); }

    // ─── SURFACE DVE (0.23.61) : la base commune des éditeurs (BobiEditor.surface) ──────────────
    // Décision de Cyril du 30/10 : un seul éditeur, les mêmes gestes partout. Chaque couche DVE
    // (keyers et DSK) est un rectangle d'un cadre au format de la sortie. Sélection (Maj ou Ctrl/⌘,
    // référence = DERNIER touché, qui devient la couche affichée au panneau), glisser, poignée au
    // format de la source (Alt = autour du centre), aimant, flèches, aligner / même taille /
    // distribuer, annuler/rétablir, copier/coller : TOUT vient de la base. Ne restent ici que ce qui
    // est propre au mélangeur : la conversion d'unités, le dessin, l'envoi au moteur.
    //
    // CORRESPONDANCE MOTEUR (script.py, _sl_keyer_geom ; bornes _KEYER_NUM) :
    //   (x, y) = CENTRE de l'image placée, en fraction de la sortie (cx = x·W, cy = y·H) ;
    //   scale  = largeur/W ET hauteur/H : l'image garde le format de la sortie, qui est celui de sa
    //            source (le moteur la réduit de W×H à scale·W × scale·H) ;
    //   bornes : x, y ∈ [0, 1] (le centre reste dans le cadre, l'image peut en sortir de MOITIÉ),
    //            scale ∈ [0.05, 1] ; le moteur arrondit ensuite au pixel pair (chroma), rien à imiter ;
    //   masque : rogne l'image placée SANS la déplacer — dessiné, jamais converti.
    // Unités de la surface = PIXELS DE SORTIE (flèche = 1 px, Maj = 10) :
    //   rect = {x:(x−s/2)·W, y:(y−s/2)·H, w:s·W, h:s·H}  ⇄  x = (rx+rw/2)/W, y = (ry+rh/2)/H, s = rw/W.
    // Envoi : aperçu PENDANT le geste (POST /keyer/transform, au plus un par couche toutes les 100 ms),
    // puis validation EN LOT au relâcher (un POST par couche touchée, même endpoint que les rotatifs,
    // persisté par le proxy de l'orchestrateur : rien n'est perdu au redéploiement).
    const DVE_SMIN=0.05, DVE_SMAX=1, DVE_MARGIN=0.25, DVE_LIVE_MS=100;
    let _dve=null, dveDrag=null, dveEditUntil=0, dveTimers={}, dveSnap=true, dveUnbind=null;
    const r4=v=>Math.round(v*1e4)/1e4;
    const clampN=(v,a,b)=>Math.max(a,Math.min(b,v));
    // Format de SORTIE du mélangeur (paramètres du conteneur ; défauts du moteur : 1280×720).
    function dveOut(){
        const p=setupParams||{};
        let W=parseInt(p.width,10)||1280, H=parseInt(p.height,10)||720;
        W-=W%2; H-=H%2;
        return {W,H};
    }
    function dveRect(k){ const {W,H}=dveOut(), s=k.scale; return {x:(k.x-s/2)*W, y:(k.y-s/2)*H, w:s*W, h:s*H}; }
    function dveParams(r){
        const {W,H}=dveOut();
        return {x:r4(clampN((r.x+r.w/2)/W,0,1)), y:r4(clampN((r.y+r.h/2)/H,0,1)), scale:r4(clampN(r.w/W,DVE_SMIN,DVE_SMAX))};
    }
    const isDve=k=>!!k&&k.type==='dve';
    function dveIdx(){ return layers.map((k,i)=>isDve(k)?i:-1).filter(i=>i>=0); }
    // Couche affichée au panneau (rubrique Keyers ou DSK).
    function dveShown(){
        if(sideSecCur()==='dsk'&&dsks.length) return keyers.length+Math.min(sideDsk,dsks.length-1);
        return Math.min(sideKeyer,Math.max(0,keyers.length-1));
    }
    function dveBusy(){ return !!dveDrag||keyerKnobDragging()||Date.now()<dveEditUntil; }
    function dveKeepLocal(fresh){
        fresh.forEach((f,i)=>{ const o=layers[i]; if(isDve(f)&&isDve(o)){ f.x=o.x; f.y=o.y; f.scale=o.scale; } });
    }
    function dveSurf(){
        if(_dve||!window.BobiEditor||!window.BobiEditor.surface) return _dve;
        _dve=window.BobiEditor.surface({
            objets:()=>{ const {W,H}=dveOut();
                return layers.map(k=>isDve(k)?Object.assign(dveRect(k),{format:W/H, min:DVE_SMIN*H, maxW:DVE_SMAX*W, maxH:DVE_SMAX*H}):null); },
            cadre:()=>{ const {W,H}=dveOut(); return {x:0,y:0,w:W,h:H}; },
            ecrire:(i,r)=>{ const k=layers[i]; if(!isDve(k)) return; Object.assign(k,dveParams(r)); if(dveDrag) dveLive(i); },
            rendu:()=>{ dveDraw(); dveKnobsSync(); },
            valider:idx=>{ dveCommit(idx); },
        },{
            horsCadre:true,
            bornesCentre:()=>{ const {W,H}=dveOut(); return {x0:0,x1:W,y0:0,y1:H}; },
            tol:()=>8*dvePxScale(), aimant:()=>dveSnap,
            pas:{fleche:1, maj:10}, rectangle:true,
        });
        return _dve;
    }
    // Envoi au moteur : la géométrie d'une couche, par l'endpoint des rotatifs (keyer ou DSK).
    function dveSend(i){
        const k=layers[i]; if(!k) return Promise.resolve(false);
        return keyerPost('transform',{keyer:i+1, x:k.x, y:k.y, scale:k.scale, border_width:k.border_width});
    }
    function dveLive(i){
        dveEditUntil=Date.now()+1500;
        if(dveTimers[i]) return;
        dveTimers[i]=setTimeout(()=>{ dveTimers[i]=null; dveSend(i); },DVE_LIVE_MS);
    }
    function dveCommit(idx){
        dveEditUntil=Date.now()+1500;
        idx.forEach(i=>{ if(dveTimers[i]){ clearTimeout(dveTimers[i]); dveTimers[i]=null; } });
        const lot=Promise.all(idx.map(dveSend));
        if(_dve) _dve.memoriser();
        return lot;
    }
    // Les rotatifs x / y / taille suivent la surface et l'état (sauf celui qu'on tourne).
    function dveKnobsSync(){
        keyerKnobs.forEach(({c,i,g,f})=>{
            if(g!=='transform'||(f!=='x'&&f!=='y'&&f!=='scale')) return;
            const k=layers[i]; if(!k||k[f]==null) return;
            c.set(k[f]);                  // n'émet rien, et ne touche pas un rotatif sous le doigt
        });
    }
    // La sélection de la surface suit la couche affichée au panneau (référence = elle).
    function dveSync(){
        const S=_dve, i=dveShown(); if(!S) return;
        if(!isDve(layers[i])){ S.vider(); return; }      // 0.23.81: no DVE on the page, nothing selected
        if(S.primaire===i) return;
        if(S.sel.includes(i)) S.primaire=i; else { S.sel=[i]; S.primaire=i; }
    }
    // …et le panneau suit la référence de la surface (après le geste, jamais pendant).
    function dveFollow(){
        const S=_dve; if(!S||S.primaire==null||S.primaire===dveShown()) return;
        sideEditKeyer(S.primaire);
    }
    function dveSurfaceHtml(){
        if(!layers.some(isDve)) return '';
        const {W,H}=dveOut();
        return `<div class="mx-dve" role="group" aria-label="${esc(T('plugin.mixer.dve_title','Placement DVE'))}">
            <span class="mx-preset-section-label">${esc(T('plugin.mixer.dve_title','Placement DVE'))}</span>
            <div class="ctl-toolbar mx-dve-tools"></div>
            <canvas class="mx-dve-cv" tabindex="0" style="aspect-ratio:${W}/${H}" aria-label="${esc(T('plugin.mixer.dve_aria','Placement des couches DVE dans l\'image de sortie'))}"></canvas>
            <p class="meta mx-dve-hint">${esc(T('plugin.mixer.dve_hint','Toucher un DVE pour le régler · Maj ou Ctrl+clic (ou « Sélection multiple ») : plusieurs, la référence est le dernier touché · coin bas-droit : taille au format de la source (Alt ou « Depuis le centre » : autour du centre) · flèches : 1 pixel de la sortie (Maj : 10).'))}</p>
        </div>`;
    }
    function dveMount(){
        const S=dveSurf(); if(!S) return;
        const {W,H}=dveOut();
        $all('.mx-dve').forEach(host=>{
            const cv=host.querySelector('.mx-dve-cv');
            if(cv&&!cv._dveBound){
                cv._dveBound=true;
                cv.addEventListener('pointerdown',dveDown); cv.addEventListener('pointermove',dveMove);
                cv.addEventListener('pointerup',dveUp); cv.addEventListener('pointercancel',dveUp);
                const w=Math.max(240,Math.round((cv.clientWidth||360)*((typeof window!=='undefined'&&window.devicePixelRatio)||1)));
                cv.width=w; cv.height=Math.round(w*H/W);
            }
            const tb=host.querySelector('.mx-dve-tools');
            if(tb&&!tb._dveBound){ tb._dveBound=true; dveToolbar(tb); }
        });
        if(!dveUnbind) dveUnbind=dveKeys();
        // No surface on the page (the layer shown is not a DVE): nothing stays selected, so no key,
        // paste or « select all » can move a DVE that is not on screen.
        if(!$all('.mx-dve').length){ S.vider(); return; }
        dveSync(); dveDraw();
    }
    function dveReset(){
        if(dveUnbind){ try{ dveUnbind(); }catch(_){} dveUnbind=null; }
        Object.keys(dveTimers).forEach(i=>{ if(dveTimers[i]) clearTimeout(dveTimers[i]); });
        dveTimers={}; _dve=null; dveDrag=null; dveEditUntil=0;
    }
    // Cadre dans le canevas : marge autour (une image peut sortir de moitié), même format.
    function dveView(cv){
        const {W,H}=dveOut(), FW=cv.width/(1+2*DVE_MARGIN), FH=FW*H/W;
        return {MX:DVE_MARGIN*FW, MY:(cv.height-FH)/2, FW, FH, k:FW/W};
    }
    // Pixels de sortie par pixel de canevas (tolérances de l'aimant et des poignées).
    function dvePxScale(cv){
        cv=cv||(EL&&EL.querySelector('.mx-dve-cv'));
        return (cv&&cv.width)?1/dveView(cv).k:1;
    }
    function dvePos(e){
        const cv=e.currentTarget||e.target, b=cv.getBoundingClientRect(), v=dveView(cv);
        const px=(e.clientX-b.left)*cv.width/(b.width||cv.width), py=(e.clientY-b.top)*cv.height/(b.height||cv.height);
        return {cv, x:(px-v.MX)/v.k, y:(py-v.MY)/v.k};
    }
    // Touché : la couche du dessus d'abord (DSK au-dessus des keyers, keyer N au-dessus de N−1) ;
    // la poignée = coin bas-droit, plus large au doigt.
    function dveHit(x,y,touch,cv){
        const tol=(touch?22:10)*((typeof window!=='undefined'&&window.devicePixelRatio)||1)*dvePxScale(cv);
        // La poignée de la RÉFÉRENCE passe avant tout : elle reste saisissable sous une autre couche.
        const p=_dve&&_dve.primaire;
        if(p!=null&&isDve(layers[p])){ const r=dveRect(layers[p]); if(Math.abs(x-(r.x+r.w))<=tol&&Math.abs(y-(r.y+r.h))<=tol) return {i:p, poignee:true}; }
        for(let i=layers.length-1;i>=0;i--){
            if(!isDve(layers[i])) continue;
            const r=dveRect(layers[i]);
            if(Math.abs(x-(r.x+r.w))<=tol&&Math.abs(y-(r.y+r.h))<=tol) return {i, poignee:true};
            if(x>=r.x&&x<=r.x+r.w&&y>=r.y&&y<=r.y+r.h) return {i, poignee:false};
        }
        return null;
    }
    function dveDown(e){
        if(e.button!==undefined&&e.button!==0) return;
        const S=dveSurf(); if(!S) return;
        const p=dvePos(e), h=dveHit(p.x,p.y,e.pointerType==='touch',p.cv);
        try{ p.cv.focus(); }catch(_){}
        // Poignée d'un DVE qui n'est pas la référence : il le devient (comme un clic).
        if(h&&h.poignee&&S.primaire!==h.i){
            S.selectionner(h.i, S.sel.includes(h.i)?{shiftKey:false}:e);
            if(S.primaire!==h.i) S.selectionner(h.i,{});
        }
        const geste=S.appui({x:p.x,y:p.y}, h, e);
        dveDraw();
        if(!geste){ dveFollow(); return; }
        dveDrag={i:h?h.i:null};
        if(e.preventDefault) e.preventDefault();
        try{ p.cv.setPointerCapture(e.pointerId); }catch(_){}
    }
    function dveMove(e){
        if(!dveDrag){
            const cv=e.currentTarget||e.target;
            if(cv&&cv.style&&cv.getBoundingClientRect){ const p=dvePos(e), h=dveHit(p.x,p.y,e.pointerType==='touch',cv);
                cv.style.cursor=h?(h.poignee?'nwse-resize':'move'):'default'; }
            return;
        }
        const p=dvePos(e);
        dveSurf().glisse({x:p.x,y:p.y}, e);
    }
    function dveUp(){
        if(!dveDrag) return;
        dveDrag=null;
        dveSurf().relache();       // la base valide : lot de POST + historique
        dveDraw(); dveFollow();
    }
    function dveTool(nom,arg){
        const S=dveSurf(); if(!S) return null;
        const r=S.outil(nom,arg);
        if(r===null){
            const n=nom==='distribuer'?3:2;
            if(S.sel.length<n) TOAST(n===3?T('editor.select3','Sélectionnez au moins 3 éléments (Maj ou Ctrl+clic).')
                                         :T('editor.select2','Sélectionnez au moins 2 éléments (Maj ou Ctrl+clic).'),'warning');
        }
        dveDraw();
        return r;
    }
    function dveToolbar(tb){
        const C=window.MXLControls, E=window.BobiEditor, S=dveSurf();
        if(!C||!C.toolGroup||!S) return;
        const SVG=C.ICONS||{};
        tb.appendChild(C.toolGroup(T('plugin.mixer.dve_group_align','Aligner'), [
            ['align_left','dve_align_left','Aligner à gauche','left'], ['align_hcenter','dve_align_hcenter','Centrer horizontalement','hcenter'],
            ['align_right','dve_align_right','Aligner à droite','right'], ['align_top','dve_align_top','Aligner en haut','top'],
            ['align_vcenter','dve_align_vcenter','Centrer verticalement','vcenter'], ['align_bottom','dve_align_bottom','Aligner en bas','bottom'],
        ].map(([ic,k,fb,m])=>[SVG[ic], T('plugin.mixer.'+k,fb), ()=>dveTool('aligner',m)])));
        tb.appendChild(C.toolGroup(T('plugin.mixer.dve_group_size','Taille'), [
            ['size_w','dve_size_w','Même largeur que la référence','w'], ['size_h','dve_size_h','Même hauteur que la référence','h'],
            ['size_both','dve_size_both','Même taille que la référence','both'],
        ].map(([ic,k,fb,m])=>[SVG[ic], T('plugin.mixer.'+k,fb), ()=>dveTool('egaliser',m)])));
        tb.appendChild(C.toolGroup(T('plugin.mixer.dve_group_distribute','Distribuer'), [
            ['distribute_h','dve_distribute_h','Distribuer horizontalement (3 minimum)','h'], ['distribute_v','dve_distribute_v','Distribuer verticalement (3 minimum)','v'],
        ].map(([ic,k,fb,m])=>[SVG[ic], T('plugin.mixer.'+k,fb), ()=>dveTool('distribuer',m)])));
        // Édition : les actions COMMUNES, les mêmes que le clavier — le seul chemin au doigt.
        if(E&&E.actionsEdition) tb.appendChild(C.toolGroup(T('editor.group_edit','Édition'),
            E.actionsEdition().map(a=>[SVG[a.ico], a.label, ()=>{ S.agir(a.action); dveDraw(); }])));
        // Verrous AU DOIGT (équivalents de Maj et d'Alt, portés par la base) et aimant.
        const row=document.createElement('div');
        row.className='mx-dve-locks';
        row.innerHTML=E.verrousHtml(S)
            +`<label class="toggle-inline" title="${esc(T('plugin.mixer.dve_snap_tip','Aimante aux bords et au centre du cadre et aux autres DVE ; les flèches le contournent.'))}">
                <input type="checkbox" class="ctl-switch" data-dvesnap ${dveSnap?'checked':''}><span>${esc(T('plugin.mixer.dve_snap','Aimant'))}</span></label>`;
        E.lierVerrous(row,S);
        const sn=row.querySelector('[data-dvesnap]');
        if(sn) sn.addEventListener('change',()=>{ dveSnap=!!sn.checked; $all('[data-dvesnap]').forEach(x=>{ x.checked=dveSnap; }); });
        tb.appendChild(row);
    }
    // Clavier et historique : ceux de la base (surface.clavier). Actif quand le focus est dans la
    // surface. Copier/coller = les RÉGLAGES du keyer (kind bobi.mixer.keyer, le même que « Copier les
    // réglages ») ; l'historique porte les réglages complets des couches (un collage s'annule aussi).
    function dveKeys(){
        const S=dveSurf(); if(!S||typeof document==='undefined'||!document.addEventListener) return null;
        return S.clavier({
            actif:()=>{ const ae=document.activeElement; return !!(EL&&ae&&ae.closest&&ae.closest('.mx-dve')&&EL.contains(ae)); },
            kind:CLIP_KIND, profondeur:100,
            etat:()=>layers.map(k=>k?keyerSettingsOf(k):null),
            restaurer:st=>dveRestore(st),
            fragment:()=>{ const i=S.primaire; if(i==null||!layers[i]) return null;
                           keyerCopy(i); return {v:1, settings:keyerSettingsOf(layers[i]), from:kName(i)}; },
            poser:d=>dvePaste(d),
            tout:()=>{ S.sel=dveIdx(); S.primaire=S.sel.length?S.sel[S.sel.length-1]:null; },
            apres:()=>{ dveSync(); dveDraw(); dveKnobsSync(); },
            titreAide:T('plugin.mixer.dve_keys','Raccourcis du placement DVE'),
        });
    }
    function dveApply(k,settings){
        KEYER_COPY_FIELDS.forEach(f=>{ if(f in settings) k[f]=settings[f]; });
        if(settings.mask) k.mask=Object.assign({},settings.mask);
    }
    function dveRestore(st){
        let retype=false;
        const lot=[];
        (st||[]).forEach((d,i)=>{
            const k=layers[i]; if(!k||!d) return;
            if(JSON.stringify(keyerSettingsOf(k))===JSON.stringify(d)) return;
            if(d.type!==k.type) retype=true;
            dveApply(k,d);
            lot.push(keyerPostJson('settings',{keyer:i+1, settings:d}));
        });
        if(retype) Promise.all(lot).then(()=>fetchState({fullRebuild:true}));
    }
    function dvePaste(d){
        const clip=clipOf({data:d}); const S=_dve;
        if(!clip||!S||!S.sel.length) return false;
        const settings={}; KEYER_COPY_FIELDS.forEach(f=>{ if(f in clip.settings) settings[f]=clip.settings[f]; });
        if(clip.settings.mask) settings.mask=clip.settings.mask;
        const lot=S.sel.map(i=>{ dveApply(layers[i],settings); return keyerPostJson('settings',{keyer:i+1, settings}); });
        Promise.all(lot).then(()=>fetchState({fullRebuild:true}));
        TOAST(T('plugin.mixer.k_pasted','Réglages collés sur {name}').replace('{name}', S.sel.map(kName).join(', ')));
        return true;
    }
    function dveColor(cv,name,fb){
        try{ const v=getComputedStyle(cv).getPropertyValue(name).trim(); return v||fb; }catch(_){ return fb; }
    }
    function dveDraw(){
        if(!EL) return;
        const S=_dve;
        $all('.mx-dve-cv').forEach(cv=>{
            const g=cv.getContext&&cv.getContext('2d'); if(!g) return;
            const v=dveView(cv), k=v.k;
            const acc=dveColor(cv,'--accent','#4c8dff'), mut=dveColor(cv,'--text-muted','#8a8f98'),
                  bg=dveColor(cv,'--canvas-bg',dveColor(cv,'--bg','#111')), bd=dveColor(cv,'--border','#555'),
                  txt=dveColor(cv,'--text-strong','#fff');
            g.clearRect(0,0,cv.width,cv.height);
            g.fillStyle=bg; g.fillRect(v.MX,v.MY,v.FW,v.FH);
            g.strokeStyle=bd; g.lineWidth=1; g.setLineDash([]); g.strokeRect(v.MX+0.5,v.MY+0.5,v.FW-1,v.FH-1);
            const sel=S?S.sel:[], prim=S&&S.primaire!=null?S.primaire:dveShown();
            const fs=Math.max(11,Math.round(cv.width/40));
            g.font=`${fs}px system-ui, sans-serif`; g.textBaseline='top';
            layers.forEach((L,i)=>{
                if(!isDve(L)) return;
                const r=dveRect(L), x=v.MX+r.x*k, y=v.MY+r.y*k, w=r.w*k, h=r.h*k;
                const on=sel.includes(i), act=i===prim, m=L.mask||{};
                g.globalAlpha=act?0.30:on?0.20:0.10; g.fillStyle=act||on?acc:mut; g.fillRect(x,y,w,h);
                // masque : la part retirée de l'image placée (elle ne bouge pas)
                if(m.left||m.right||m.top||m.bottom){
                    g.globalAlpha=0.45; g.fillStyle=bg;
                    g.fillRect(x,y,w*(m.left||0),h); g.fillRect(x+w*(1-(m.right||0)),y,w*(m.right||0),h);
                    g.fillRect(x,y,w,h*(m.top||0)); g.fillRect(x,y+h*(1-(m.bottom||0)),w,h*(m.bottom||0));
                }
                g.globalAlpha=1;
                g.strokeStyle=act||on?acc:mut; g.lineWidth=act?3:on?2:1; g.setLineDash(act||on?[]:[4,3]);
                g.strokeRect(x,y,w,h); g.setLineDash([]);
                g.fillStyle=act?acc:txt; g.fillText(kName(i)+(L.active?' ●':''),x+4,y+3);
                if(act){ const hs=Math.max(8,Math.round(cv.width/60)); g.fillStyle=acc; g.fillRect(x+w-hs,y+h-hs,hs,hs); }
            });
            const rs=S&&S.rectSel;          // rectangle de sélection en cours (unités de sortie)
            if(rs){ g.save(); g.strokeStyle=acc; g.lineWidth=1; g.setLineDash([4,3]);
                    g.strokeRect(v.MX+rs.x*k+0.5,v.MY+rs.y*k+0.5,rs.w*k,rs.h*k); g.restore(); }
            (S&&S.guides||[]).forEach(gd=>{
                g.strokeStyle=acc; g.lineWidth=1; g.setLineDash([3,3]); g.beginPath();
                if(gd.axe==='v'){ const X=v.MX+gd.pos*k; g.moveTo(X,0); g.lineTo(X,cv.height); }
                else { const Y=v.MY+gd.pos*k; g.moveTo(0,Y); g.lineTo(cv.width,Y); }
                g.stroke(); g.setLineDash([]);
            });
        });
    }

    // ─── Actions ──────────────────────────────────────────
    async function mxCall(path,body,{fullRebuild=true}={}){
        try{ const r=await fetch(`/api/containers/${VMID}/plugin/${path}`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(meBody(path,body||{}))});
             if(!r.ok){ let j=null; try { j=await r.json(); } catch (_) {} throw new Error(j&&j.code?engineErr(j,r.status):'HTTP '+r.status); } clearError(); }
        catch(e){ showError(`${path} : ${e.message}`); }
        await fetchState({fullRebuild});
    }
    // Persistance des réglages d'exploitation (dissolve_ms/overlay_*) : route orchestrateur
    // /control/config (≠ /plugin/*) — persiste en DB + hot-push, survit au redeploy.
    async function configCall(body){ if(VMID==null) return; try{const r=await fetch(`/api/containers/${VMID}/control/config`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}); if(!r.ok) throw new Error('HTTP '+r.status); clearError();}catch(e){showError("Config : "+e.message);} }
    // Durée de l'AUTO : M/E 1 = réglage persisté par l'orchestrateur ; M/E k = le moteur (/config {me}),
    // persistée avec son document (delays.mes) — 0.23.76.
    function dissolveMsCommit(src){ const el=(src&&src.value!=null)?src:$('#mx-dissolve-ms'); const v=parseDur(el&&el.value);
        $all('#mx-dissolve-ms, [data-set-dur]').forEach(x=>{ if(x&&x!==el) x.value=frameRate?fmtDur(v):String(v); }); if(el&&frameRate) el.value=fmtDur(v); if(nMes>1&&meCur!==1) mxCall('config',{dissolve_ms:v},{fullRebuild:false}); else configCall({dissolve_ms:v}); }
    function clickPgm(i){ mxCall('pgm',{input:i},{fullRebuild:false}); }
    function clickPvw(i){ mxCall('pvw',{input:i},{fullRebuild:false}); }
    async function keyerCut(){ keyer.active=!keyer.active; keyerRefreshActiveUi(); keyerStripRefresh(); if(VMID==null) return; try{const r=await fetch(`/api/containers/${VMID}/plugin/keyer/active`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(meBody('keyer/active',{active:keyer.active}))}); if(!r.ok) throw new Error('HTTP '+r.status); clearError();}catch(e){showError("Toggle keyer : "+e.message);} }
    function dskToggle(){ dskEnabled=!dskEnabled; dskRefreshUi(); configCall({overlay_enabled:dskEnabled}); }
    function take(forceDurationMs){ let dur; if(forceDurationMs===0){dur=0;}else{const el=$('#mx-dissolve-ms'); dur=parseDur(el&&el.value);} if(dur>0&&!(tbarCtl&&tbarCtl.isDragging())) tbarRunDissolve(dur); mxCall('take',{duration_ms:dur},{fullRebuild:false}); }
    function applyOverlayUrl(){ const el=$('#mx-overlay-url'); const url=(el.value||'').trim(); configCall({overlay_url:url||null}); }

    function mount(el, vmid, ctx){
        if(pollTimer){clearInterval(pollTimer); pollTimer=null;}
        eventsStop();
        dskPreviewStop();
        dveReset();
        EL=el; VMID=vmid; TOAST=(ctx&&ctx.toast)||(()=>{});
        state=null; errorMsg=null; mixSendPending=false; dskEnabled=false;
        preset={mode:"dissolve",wipe:{direction:"horizontal",reverse:false,alternate:false,softness:0.10}};
        keyers=[defaultKeyer()]; keyer=keyers[0];
        dsks=[]; layers=keyers.slice(); dskEngine=false;
        targets={bgd:true,keyers:[false]};
        // Identité du mélangeur pour les préférences de poste : l'instance si le shell la donne
        // (elle survit au recreate), sinon le vmid.
        const inst=(ctx&&ctx.instance)||{};
        SCOPE=inst.instance_uuid||inst.hostname||null;
        nMes=1; meRaw=null; mePages={}; meCur=1; setSaved=null; setNavLast='';
        if(el&&el.addEventListener) el.addEventListener('click', onDeskClick, true);   // « Suivre le pupitre »
        try { meCur=Math.max(1,parseInt(localStorage.getItem(meScope())||'1',10)||1); } catch (_) {}
        rowPrefs=rowPrefsLoad();
        // Fragment statique (control.html) : traduit AVANT le premier rendu, sinon un éclair de
        // français apparaît sur une interface anglaise à chaque ouverture du panneau.
        if(window.t) el.querySelectorAll('[data-i18n]').forEach(n=>{
            const v=window.t(n.dataset.i18n);
            if(v && v!==n.dataset.i18n) n.textContent=v;
        });
        // Tally (0.23.81): the cache read by tallyMonter is per mixer — forget the previous one, or the
        // switches of the mixer opened first show on every mixer opened after it (tab or panel alike).
        tallyCfg=null; tallyCtl=null; tallyEnVol.clear();
        setupPending=false; setupParams=null; setupHost=(inst&&inst.hostname)||''; wizRoot=null; wizApi=null; setupBanner=null;
        fetchState({fullRebuild:true}).then(()=>{ eventsStart(); setupCheck(); });
        pollTimer=setInterval(()=>fetchState({fullRebuild:false}),2000);
    }
    function unmount(){
        if(pollTimer){clearInterval(pollTimer); pollTimer=null;}
        eventsStop();
        // A tally write still in its 400 ms window is SENT, not dropped — to the mixer it was made on
        // (vmid captured by tallySet), never to the one mounted next (0.23.81).
        Object.keys(tallyTimers).forEach(k=>{ clearTimeout(tallyTimers[k]); delete tallyTimers[k];
            const p=tallyPending[k]; delete tallyPending[k]; if(p) tallyPoster(k, p.valeur, 6, p.vmid); });
        dskPreviewStop(); if(tbarCtl){ try{ tbarCtl.destroy(); }catch(_){} tbarCtl=null; }
        if(busRO){ try{ busRO.disconnect(); }catch(_){} busRO=null; }
        Object.values(wipeKnobs).forEach(c=>{ try{ c.destroy(); }catch(_){} }); wipeKnobs={};
        compDestroy(); if(compRaf&&typeof cancelAnimationFrame==='function') cancelAnimationFrame(compRaf); compRaf=0;
        patternKnobs.forEach(c=>{ try{ c.destroy(); }catch(_){} }); patternKnobs=[];
        keyerKnobs.forEach(x=>{ try{ x.c.destroy(); }catch(_){} }); keyerKnobs=[];
        dveReset();
        if(wipePostTimer){ clearTimeout(wipePostTimer); wipePostTimer=null; }
        if(wizApi){ try{ wizApi.close(); }catch(_){} wizApi=null; }
        wizRoot=null; setupBanner=null; syncBanner=null;
        if(EL&&EL.removeEventListener) EL.removeEventListener('click', onDeskClick, true);
        if(setSaved) setLeave();
        EL=null; VMID=null;
    }

    const exp={mount,unmount,clearError,
        // « Réglages » tab (0.23.80): go to a zone, « Suivre le pupitre », a desk touch (as the click
        // listener sees it), the zone shown.
        setGo, setFollowSet, deskTouch, setZoneCur:()=>setZoneCur(),
        // Assistant de configuration (0.23.56) : ouvrir (⚙ → Assistant, bandeau), actions du ⚙ du shell.
        wizOpen:()=>wizOpen(), settingsActions,targetToggle,modeIconClick,wipeIconClick,reverseToggle,dirModeSet,wipeSymToggle,wipeColorSet,
        // Volets composés (0.23.47) : éditer (nom ou null = nouveau), action (save, recall, delete, close).
        compEdit, compAction, compOp, compShape, compFlag, compOpenFromDesk,
        // Bibliothèque commune (0.23.54) : choisir un volet (id), action (next, copy, delete), verser.
        libPick, libAction, compShare,
        compDraft:()=>compDraft, compPreview:(a,C,W,H)=>compMix(a,C,W||32,H||18),
        // Rotatifs des keyers montés (0.23.65) : gardes et pupitres les pilotent comme un geste.
        keyerKnobs:()=>keyerKnobs.slice(),
        // Rangées de sources paginées (0.23.66) : SHIFT d'écran, et le calcul (gardes).
        busShift, busFit, busLayout, busResize, busState:()=>({cap:busCap, page:busPage}),
        // Plusieurs M/E (0.23.76) : pupitre sur un M/E, bancs compacts, LIÉ — et le calcul (gardes).
        meFocus, meBus, meShift, meTarget, meKeyerAir, meTake, meLinked, meView, meLoopSet,
        meState:()=>({n:nMes, cur:meCur, pages:Object.assign({},mePages)}),
        // Surface DVE (0.23.61) : gestes au pointeur, conversions d'unités, surface (gardes, pupitres).
        dveDown,dveMove,dveUp,dveRect,dveParams,dveSurface:()=>dveSurf(),dveLayers:()=>layers,dveTool:(nom,arg)=>dveTool(nom,arg),
        clickPgm,clickPvw,keyerCut,dskToggle,take,applyOverlayUrl,dissolveMsCommit,
        // Geste d'un DSK (0.23.52) : cut, auto, tie — même chemin que les touches de la rangée DSK.
        dskAct:(j,act)=>dskButton(j,act),
        auxPick, auxShift, auxFold, auxSet, auxAdd, auxRemove, pubSet,
        tallySet,tallyMap,setView,sideToggle,sideClose,sideSecSet,sideEditKeyer,keyerRowPick,
        // Sorties programme (0.23.53) : couche × sortie, tally, base du PVW (à chaud) ; forme (↻).
        outLayer,outTally,outPvwBase,outName,outAdd,outRemove,outPvwToggle,outCancel,outApply,outMe,
        // Liens de bus et tables (0.23.77) : tables (brouillon local, enregistrées entières), liens, table de sortie, puce LIEN.
        lkTblNew,lkTblCancel,lkTblField,lkRowAdd,lkRowSet,lkRowDel,lkTblSave,lkTblDel,lkLinkField,lkLinkToggle,lkLinkDel,lkNewField,lkLinkAdd,lkOutTable,
        linkChipHtml,busLabel,
        // Automatique selon la source (0.23.78) : puce AUTO du pupitre, bloc du ⚙ (gardes).
        kfChipHtml,kfSideHtml,
        // Relire /state maintenant (gardes, pupitres) : même chemin que l'interrogation.
        refresh:()=>fetchState(),
        // Changement d'un champ de keyer (type, input, key_input, ccolor) : même chemin que les champs.
        keyerField:(i,act,v)=>keyerSelect(i,act,v),
        autoOpen, autoPick, autoSet, autoSrc, autoBulk, autoFilterSet,
        // Geste de keyer par son nom (onair, auto, clean, edit, rowfill, rowkey, copy, paste, psave,
        // recall, pdelete, cswatch, pshape) : même chemin que les boutons — pour un pupitre ou un raccourci.
        keyerAct:(i,act,name,v)=>keyerButton(i,act,{dataset:{name,v},setAttribute(){}})};
    window.__mx=exp;
    return exp;
})();
