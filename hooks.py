# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 BOBI SAS, France
# Auteur : Cyril Mazouer, pour le compte de BOBI SAS
# Distribué sous licence GNU GPL v3 (ou ultérieure) ; voir le fichier LICENSE.

_CONFIG_KEYS = frozenset(("dissolve_ms", "overlay_enabled", "overlay_url"))


def _mirror_dsk1(new_params, body):
    """Mélangeur 0.23.52 : l'habillage EST le DSK 1, dont l'état persisté vit dans le document des
    délais (`delays.dsks[0]` : url, active). Ce document fait foi au démarrage dès qu'il porte
    `dsks` ; overlay_url / overlay_enabled n'en sont alors que le reflet. On y recopie donc ce que
    l'on vient de persister, sinon un redéploiement reprendrait l'ancienne valeur du document."""
    doc = new_params.get("delays")
    if not isinstance(doc, dict) or not isinstance(doc.get("dsks"), list) or not doc["dsks"]:
        return
    d1 = doc["dsks"][0]
    if not isinstance(d1, dict):
        return
    doc = dict(doc)
    d1 = dict(d1)
    if "overlay_url" in body:
        d1["url"] = new_params["overlay_url"] or ""
    if "overlay_enabled" in body:
        d1["active"] = bool(new_params["overlay_enabled"])
    doc["dsks"] = [d1] + list(doc["dsks"][1:])
    new_params["delays"] = doc


def control_action(action, body, params, ctx):
    """POST /api/containers/<vmid>/control/config.
    Persiste dissolve_ms/overlay_enabled/overlay_url (scope user, jusqu'ici perdus au
    redeploy) et les pousse à chaud. dissolve_ms → :8082/config (le nouvel endpoint gère
    aussi l'overlay) ; overlay seul → :8082/overlay (endpoint EXISTANT, déjà présent sur
    tous les mixers déployés → pas de repli redeploy sur un mixer à l'antenne).
    0.23.52 : l'overlay est le DSK 1 — sa copie dans le document des délais suit (_mirror_dsk1).

    0.23.53 : action « outputs » (POST /api/containers/<vmid>/control/outputs) — la liste des
    sorties programme, cf. outputs_apply. Forme changée (sortie ajoutée, retirée ou renommée, PVW
    ajouté ou retiré) → redéploiement (hot_endpoint None), et seulement avec `confirm: true` : des
    abonnés peuvent être débranchés et l'antenne est coupée quelques secondes — la page les liste
    d'abord (GET /api/containers/<vmid>/flow_consumers). Forme inchangée → à chaud (/outputs).
    0.23.55 : le LIBELLÉ seul d'une sortie (même flux, ex. « CLEAN » → « Clean ») passe à chaud : nom
    poussé au moteur, `refresh_wiring` pour que l'orchestrateur republie le sender NMOS."""
    if action == "outputs":
        new, changed = outputs_apply(body or {}, dict(params or {}), (ctx or {}).get("hostname") or "")
        renamed = _renamed_outputs(params or {}, new, (ctx or {}).get("hostname") or "")
        if renamed and not hot_rename_supported(params or {}):
            changed = True          # moteur d'avant 0.23.55 : il refuserait le nom (409) → redéploiement
        if changed:
            if body.get("confirm") is not True:
                raise ValueError("confirm_required")
            return {"params": new, "hot_endpoint": None, "hot_body": None, "redeploy": True}
        hot = {"outputs": [dict(id=o["id"], tally=o["tally"], layers=o["layers"]) for o in new["outputs"]],
               "pvw_base": new["pvw_base"]}
        res = {"params": new, "hot_endpoint": "/outputs", "hot_body": hot}
        if new.get("auxes"):
            hot["auxes"] = [dict(id=a["id"], name=a["name"], tally=a["tally"]) for a in new["auxes"]]
            if [(a["id"], a["name"]) for a in effective_auxes("", params)] != [(a["id"], a["name"]) for a in new["auxes"]]:
                res["refresh_wiring"] = True      # libellé d'un Aux : le sender NMOS est republié
        if me_pub_ports("", new):
            hot["me_publish"] = [dict(me=k, tally=col) for k, _s, col in me_pub_ports("", new)]
        if renamed:
            # 0.23.55 : LIBELLÉ seul (même flux) → à chaud : le moteur prend le nom, et l'orchestrateur
            # republie le libellé du sender NMOS (`refresh_wiring`) — aucune coupure.
            for d in hot["outputs"]:
                if d["id"] in renamed:
                    d["name"] = renamed[d["id"]]
            res["refresh_wiring"] = True
        return res
    if action == "setup":
        return setup_apply(body or {}, dict(params or {}), ctx or {})
    if action != "config":
        return None
    new_params = dict(params)
    touched = [k for k in _CONFIG_KEYS if k in body]
    if not touched:
        return {"params": new_params, "hot_endpoint": None, "hot_body": None}

    if "dissolve_ms" in body:
        try:
            new_params["dissolve_ms"] = max(0, min(10000, int(body["dissolve_ms"])))
        except Exception:
            pass
    if "overlay_enabled" in body:
        new_params["overlay_enabled"] = bool(body["overlay_enabled"])
    if "overlay_url" in body:
        u = body["overlay_url"]
        new_params["overlay_url"] = (str(u).strip() or None) if u else None
    if "overlay_enabled" in body or "overlay_url" in body:
        _mirror_dsk1(new_params, body)

    if "dissolve_ms" in body:
        hot_body = {k: new_params[k] for k in touched if k in new_params}
        return {"params": new_params, "hot_endpoint": "/config", "hot_body": hot_body}

    # Overlay seul : mapping vers les clés attendues par l'endpoint /overlay existant.
    hot_body = {}
    if "overlay_enabled" in body:
        hot_body["enabled"] = new_params["overlay_enabled"]
    if "overlay_url" in body:
        hot_body["url"] = new_params["overlay_url"]
    return {"params": new_params, "hot_endpoint": "/overlay", "hot_body": hot_body}


# ─── SORTIES PROGRAMME (0.23.53) ─────────────────────────────────────────────────────────────
# Forme des sorties (nombre, noms → flux, PVW oui/non) : décidée ICI, au déploiement — le câblage
# (`wiring_produces`) et le moteur (script.py, `_outputs_init`) la dérivent de la même façon des
# mêmes params. Couches, tally et base du PVW : à chaud (POST /outputs du moteur, persisté dans
# `delays.outputs` par control.persist) ; ce document l'emporte sur `params.outputs` pour un même id.
# Les deux copies de la règle (ici et dans script.py) sont tenues ensemble par
# tests/verif_mixer_sorties.py : même slug, mêmes sorties effectives.
MAX_OUTPUTS_PER_ME = 4               # 0.23.83: 4 outputs PER M/E (same rule as script.py)
OUTPUT_ID_PGM, OUTPUT_ID_CLEAN, OUTPUT_ID_PVW = 0, 1, 2
OUTPUT_NAME_MAX = 24
_MAX_KEYERS, _MAX_DSK = 4, 2
_NONE = (None, "", -1, "none")


def output_slug(name, oid):
    """Suffixe du flux d'une sortie (`<hostname>_<slug>`) : minuscules ASCII, [a-z0-9_], 24 au plus ;
    vide → out<id>. « PGM » → pgm, « CLEAN » → clean : les noms de flux d'avant les sorties."""
    import unicodedata
    s = unicodedata.normalize("NFKD", str(name or "")).encode("ascii", "ignore").decode("ascii").lower()
    s = "".join(c if (c.isalnum() or c == "_") else "_" for c in s)
    while "__" in s:
        s = s.replace("__", "_")
    s = s.strip("_")[:OUTPUT_NAME_MAX].strip("_")
    return s or ("out%d" % oid)


def _int(v, dflt):
    try:
        return int(v)
    except (TypeError, ValueError):
        return dflt


_MAX_MES = 4
OUTPUT_ID_ME_PVW = 100      # slot NMOS du PVW du M/E k >= 2 : 100 + k (0.23.75)
# AUX (0.23.83) : bus de sortie dont la source se choisit en exploitation — même règles que le moteur
# (script.py, _aux_init) : id 1..8, flux <hôte>_aux<id> (le NOM n'est qu'un libellé), couleur de tally.
MAX_AUX = 8
AUX_SLOT_BASE = 200         # slot NMOS d'un Aux : 200 + id (stable)
AUX_TALLY = ("none", "red", "green")


def effective_auxes(hostname, params):
    """Aux tels que le moteur les aura : [{id, name, shm, source, tally}] (params `auxes`)."""
    out = []
    for d in (params or {}).get("auxes") or ():
        if not isinstance(d, dict):
            continue
        n = _int(d.get("id"), 0)
        if not 1 <= n <= MAX_AUX or any(a["id"] == n for a in out):
            continue
        col = str(d.get("tally") or "none").strip().lower()
        out.append(dict(id=n, name=(str(d.get("name") or "").strip()[:OUTPUT_NAME_MAX] or "AUX %d" % n),
                        shm=hostname + "_aux%d" % n, source=d.get("source", 0),
                        tally=col if col in AUX_TALLY else "none"))
    return sorted(out, key=lambda a: a["id"])


def auxes_apply(want, params, hostname):
    """Liste d'Aux demandée → (liste normalisée, forme changée : un Aux ajouté ou retiré).
    Lève ValueError (message = code) : trop d'Aux, id en double, couleur ou nom illisible."""
    if not isinstance(want, list) or len(want) > MAX_AUX:
        raise ValueError("auxes: 0..%d required" % MAX_AUX)
    cur = effective_auxes(hostname, params)
    ids = set()
    norm = []
    for d in want:
        if not isinstance(d, dict):
            raise ValueError("auxes: object expected")
        n = d.get("id")
        if n is not None:
            n = _int(n, 0)
            if not 1 <= n <= MAX_AUX or n in ids:
                raise ValueError("auxes: bad id %r" % (d.get("id"),))
            ids.add(n)
        col = str(d.get("tally") or "none").strip().lower()
        if col not in AUX_TALLY:
            raise ValueError("auxes: tally %r" % (d.get("tally"),))
        src = d.get("source", 0)
        if not isinstance(src, (int, str)) or isinstance(src, bool):
            raise ValueError("auxes: source %r" % (src,))
        norm.append(dict(id=n, name=str(d.get("name") or "").strip()[:OUTPUT_NAME_MAX], source=src, tally=col))
    # Nouveaux : le plus petit id libre, sans reprendre un Aux qu'on vient de retirer (autre flux,
    # mais même UUID NMOS) tant qu'il en reste un vraiment libre.
    gone = set(a["id"] for a in cur) - ids
    for d in norm:
        if d["id"] is None:
            free = [k for k in range(1, MAX_AUX + 1) if k not in ids and k not in gone] or \
                   [k for k in range(1, MAX_AUX + 1) if k not in ids]
            d["id"] = free[0]
            ids.add(d["id"])
        if not d["name"]:
            d["name"] = "AUX %d" % d["id"]
    norm.sort(key=lambda d: d["id"])
    return norm, set(a["id"] for a in cur) != ids


def n_mes(params):
    """Nombre de M/E déployés (`mes` : un nombre ou une liste ; absent = 1) — même règle que le moteur."""
    raw = (params or {}).get("mes")
    if isinstance(raw, list):
        return max(1, min(_MAX_MES, len(raw)))
    if raw in (None, "") or isinstance(raw, bool):
        return 1
    return max(1, min(_MAX_MES, _int(raw, 1)))


def _me_entry(params, me):
    raw = (params or {}).get("mes")
    if isinstance(raw, list) and 0 < me <= len(raw) and isinstance(raw[me - 1], dict):
        return raw[me - 1]
    return {}


def me_layer_keys(params, me):
    """Clés des couches d'une sortie du M/E `me` : celles du M/E 1 (keyers et DSK), ou les
    seuls keyers k1…k<n> du M/E k (0.23.75 : les DSK suivent le M/E 1)."""
    if me == 1:
        return layer_keys(params)
    raw = _me_entry(params, me).get("n_keyers")
    nk = max(1, min(_MAX_KEYERS, _int(raw, 1) if raw not in (None, "") else 1))
    return ["k%d" % (i + 1) for i in range(nk)]


OUTPUT_ID_ME_PUB = 150      # slot NMOS du programme publié du M/E k >= 2 : 150 + k (0.23.83)


def me_pub_ports(hostname, params):
    """Programmes publiés des M/E 2…4 (`mes[k].publish`, faux par défaut) : (k, flux, couleur de tally)."""
    return [(k, hostname + "_me%d" % k, str(_me_entry(params, k).get("publish_tally") or "none"))
            for k in range(2, n_mes(params) + 1) if _as_bool(_me_entry(params, k).get("publish", False))]


def me_pvw_ports(hostname, params):
    """PVW publiés des M/E 2…4 (`mes[k].pvw`, faux par défaut) : (k, flux) — <hôte>_me<k>_pvw."""
    return [(k, hostname + "_me%d_pvw" % k) for k in range(2, n_mes(params) + 1)
            if _as_bool(_me_entry(params, k).get("pvw", False))]


def _output_me(params, d):
    me = _int(d.get("me"), 1) if d.get("me") not in (None, "") else 1
    return me if 1 <= me <= n_mes(params) else 1


def layer_keys(params):
    """Clés des couches déployées, ordre de la pile : k1…k<n_keyers>, puis d1…d<n_dsk>."""
    nk = max(1, min(_MAX_KEYERS, _int(params.get("n_keyers"), 1) if params.get("n_keyers") not in (None, "") else 1))
    raw = params.get("n_dsk")
    nd = 1 if raw in (None, "") else max(0, min(_MAX_DSK, _int(raw, 1)))
    return ["k%d" % (i + 1) for i in range(nk)] + ["d%d" % (j + 1) for j in range(nd)]


def effective_outputs(hostname, params):
    """(sorties, base du PVW) telles que le moteur les aura au démarrage : `params.outputs` ou
    l'ancien schéma (PGM toutes couches + CLEAN keyers « clean »), puis l'état à chaud persisté
    (`delays.outputs`), puis toute couche orpheline sur la sortie de base du PVW. Chaque sortie :
    {id, name, shm, tally, layers: [clés, ordre de la pile]}."""
    params = params or {}
    keys = layer_keys(params)
    dl = params.get("delays") if isinstance(params.get("delays"), dict) else {}
    raw = params.get("outputs")
    if not isinstance(raw, list) or not raw:
        kdoc = dl.get("keyers") if isinstance(dl.get("keyers"), list) else []
        clean = set("k%d" % (i + 1) for i, k in enumerate(kdoc) if isinstance(k, dict) and k.get("clean") in (True, 1, "1", "true"))
        outs = [dict(id=OUTPUT_ID_PGM, name="PGM", shm=params.get("shm_out_pgm") or (hostname + "_pgm"),
                     tally=True, layers=set(keys)),
                dict(id=OUTPUT_ID_CLEAN, name="CLEAN", shm=params.get("shm_out_clean") or (hostname + "_clean"),
                     tally=False, layers=set(k for k in keys if k in clean))]
        pvw = OUTPUT_ID_PGM
    else:
        outs, seen = [], set()
        for d in raw:
            if not isinstance(d, dict):
                continue
            oid = _int(d.get("id"), None)
            if oid is None or oid < 0 or oid == OUTPUT_ID_PVW or oid in seen:
                continue
            me = _output_me(params, d)
            if sum(1 for o in outs if o["me"] == me) >= MAX_OUTPUTS_PER_ME:
                continue
            seen.add(oid)
            name = (str(d.get("name") or "").strip()[:OUTPUT_NAME_MAX]
                    or (("ME%d PGM" % me) if me != 1 else ("OUT %d" % oid)))
            shm = str(d.get("shm") or "").strip() or (hostname + "_" + output_slug(name, oid))
            t = d.get("tally", oid == OUTPUT_ID_PGM)
            mkeys = me_layer_keys(params, me)
            outs.append(dict(id=oid, name=name, shm=shm, tally=(t.strip().lower() in ("1", "true", "yes", "on")
                                                              if isinstance(t, str) else bool(t)),
                             layers=set(k for k in (d.get("layers") or ()) if k in mkeys), me=me))
        if not any(o["id"] == OUTPUT_ID_PGM for o in outs):
            outs.insert(0, dict(id=OUTPUT_ID_PGM, name="PGM", shm=params.get("shm_out_pgm") or (hostname + "_pgm"),
                                tally=True, layers=set(keys), me=1))
            _m1 = [o for o in outs if o["me"] == 1][MAX_OUTPUTS_PER_ME:]
            outs = [o for o in outs if not any(o is x for x in _m1)]
        outs.sort(key=lambda o: o["id"])
        pvw = params.get("pvw_base", OUTPUT_ID_PGM) if "pvw_base" in params else OUTPUT_ID_PGM
        if pvw in _NONE:
            pvw = None
        else:
            pvw = _int(pvw, -1)
            if not any(o["id"] == pvw for o in outs):
                pvw = OUTPUT_ID_PGM
    byid = dict((o["id"], o) for o in outs)
    doc = dl.get("outputs")
    if isinstance(doc, dict):
        for d in doc.get("list") or ():
            o = byid.get(d.get("id")) if isinstance(d, dict) else None
            if o is None:
                continue
            if "tally" in d:
                o["tally"] = bool(d["tally"])
            if isinstance(d.get("layers"), list):
                mkeys = me_layer_keys(params, o.get("me", 1))
                o["layers"] = set(k for k in d["layers"] if k in mkeys)
        if pvw is not None and doc.get("pvw_base") in byid:
            pvw = doc["pvw_base"]
    # 0.23.75 : le PVW du M/E 1 se base sur une sortie du M/E 1 ; les couches orphelines sont
    # celles du M/E 1, rattachées à une de ses sorties.
    for o in outs:
        o.setdefault("me", 1)
    if pvw is not None and byid.get(pvw, {}).get("me", 1) != 1:
        pvw = next((o["id"] for o in outs if o["me"] == 1), None)
    if 1 < n_mes(params) and not _as_bool(_me_entry(params, 1).get("pvw", True)) and "pvw_base" not in params:
        pvw = None
    outs1 = [o for o in outs if o["me"] == 1]
    base = byid.get(OUTPUT_ID_PGM if pvw is None else pvw) or (outs1[0] if outs1 else None)
    if base is not None and base["me"] == 1:
        for k in keys:
            if not any(k in o["layers"] for o in outs1):
                base["layers"].add(k)
    multi = n_mes(params) > 1
    for o in outs:
        mkeys = me_layer_keys(params, o["me"])
        o["layers"] = [k for k in mkeys if k in o["layers"]]
        if not multi:
            o.pop("me", None)          # 1 M/E : documents inchangés
    return outs, pvw


# Libellé seul à chaud (0.23.55) : le moteur accepte un nouveau NOM sur POST /outputs tant que le flux
# ne change pas. Un moteur plus ancien répondrait 409 → le hook le traite alors comme un changement de
# forme (redéploiement confirmé) plutôt que de laisser l'orchestrateur redéployer sans confirmation.
HOT_RENAME_SINCE = (0, 23, 55)


def _version_tuple(v):
    try:
        return tuple(int(x) for x in str(v or "").strip().split(".")[:3])
    except ValueError:
        return ()


def hot_rename_supported(params):
    """Le moteur DÉPLOYÉ (`params.plugin_version`, estampillé au déploiement) prend-il un nom à chaud ?
    Version absente → non (cas sûr : redéploiement confirmé)."""
    return _version_tuple((params or {}).get("plugin_version")) >= HOT_RENAME_SINCE


def _renamed_outputs(old_params, new_params, hostname):
    """{id: nouveau nom} des sorties dont seul le LIBELLÉ change (même id, même flux)."""
    cur, _p = effective_outputs(hostname, old_params)
    byid = dict((o["id"], o) for o in cur)
    out = {}
    for o in new_params.get("outputs") or ():
        c = byid.get(o["id"])
        if c is not None and c["name"] != o["name"] and c["shm"] == o["shm"]:
            out[o["id"]] = o["name"]
    return out


def wiring_produces(hostname, params, produces):
    """Ports PRODUITS du mélangeur à sorties nommées (hook de app/plugins.py:derive_wiring). Ancien
    schéma (sans `outputs`) : None — les trois ports statiques du manifeste, inchangés. Sinon une
    sortie = un port : slot = id (UUID NMOS stable : 0 PGM, 1 CLEAN, ≥ 3), libellé = son nom,
    `tally_bus` « out:<id> » (sa liste dans /state.tally.outputs), `tally_counts` = sa case tally ;
    puis le PVW (slot 2) s'il existe."""
    multi = n_mes(params) > 1
    aux_ports = [dict(essence="video", shm=a["shm"], label=a["name"], slot=AUX_SLOT_BASE + a["id"],
                      tally_bus="aux:%d" % a["id"], tally_counts=a["tally"] != "none")
                 for a in effective_auxes(hostname, params)]
    if not multi and (not isinstance((params or {}).get("outputs"), list) or not params["outputs"]):
        # ancien schéma : les trois ports statiques du manifeste — plus les Aux (0.23.83) s'il y en a
        return (list(produces or ()) + aux_ports) if aux_ports else None
    outs, pvw = effective_outputs(hostname, params)
    ports = [dict(essence="video", shm=o["shm"], label=o["name"], slot=o["id"],
                  tally_bus="out:%d" % o["id"], tally_counts=bool(o["tally"])) for o in outs]
    if pvw is not None:
        shm = params.get("shm_out_pvw") or (hostname + "_pvw")
        st = next((p for p in produces or () if p.get("shm") == shm), None) or dict(essence="video", shm=shm, label="PVW")
        ports.append(dict(st, slot=OUTPUT_ID_PVW))
    # PVW des M/E 2…4 (0.23.75) : slot 100 + k, stable (UUID NMOS)
    for k, shm in (me_pvw_ports(hostname, params) if multi else ()):
        ports.append(dict(essence="video", shm=shm, label="PVW M/E %d" % k, slot=OUTPUT_ID_ME_PVW + k))
    for k, shm, col in (me_pub_ports(hostname, params) if multi else ()):
        ports.append(dict(essence="video", shm=shm, label="M/E %d" % k, slot=OUTPUT_ID_ME_PUB + k,
                          tally_bus="mepub:%d" % k, tally_counts=col in ("red", "green")))
    return ports + aux_ports


def outputs_apply(body, params, hostname):
    """Nouvelle liste de sorties demandée (`body.outputs`, `body.pvw_base`) → (params, forme changée).
    Lève ValueError (message = code) sur une demande refusée ; RIEN n'est appliqué alors."""
    want = body.get("outputs")
    if not isinstance(want, list) or not 1 <= len(want) <= MAX_OUTPUTS_PER_ME * n_mes(params):
        raise ValueError("outputs: 1..%d required" % (MAX_OUTPUTS_PER_ME * n_mes(params)))
    cur, cur_pvw = effective_outputs(hostname, params)
    ids = set()
    norm = []
    for d in want:
        if not isinstance(d, dict):
            raise ValueError("outputs: object expected")
        oid = d.get("id")
        if oid is not None:
            oid = _int(oid, None)
            if oid is None or oid < 0 or oid == OUTPUT_ID_PVW or oid in ids:
                raise ValueError("outputs: bad id %r" % (d.get("id"),))
            ids.add(oid)
        name = str(d.get("name") or "").strip()[:OUTPUT_NAME_MAX]
        if not name:
            raise ValueError("outputs: name required")
        me = _int(d.get("me"), 0) if d.get("me") not in (None, "") else 1
        if not 1 <= me <= n_mes(params):
            raise ValueError("outputs: unknown me %r" % (d.get("me"),))
        mkeys = me_layer_keys(params, me)
        lay = d.get("layers")
        if me != 1 and isinstance(lay, list) and any(str(k)[:1] == "d" for k in lay):
            raise ValueError("outputs: DSKs go on M/E 1 outputs only (output of M/E %d)" % me)
        if lay is not None and (not isinstance(lay, list) or any(k not in mkeys for k in lay)):
            raise ValueError("outputs: unknown layer in %r" % (lay,))
        norm.append(dict(id=oid, name=name, tally=bool(d.get("tally", oid == OUTPUT_ID_PGM)),
                         layers=(list(lay) if lay is not None else None), me=me))
        if sum(1 for x in norm if x["me"] == me) > MAX_OUTPUTS_PER_ME:
            raise ValueError("outputs: %d per M/E at most (M/E %d)" % (MAX_OUTPUTS_PER_ME, me))
    if OUTPUT_ID_PGM not in ids:
        raise ValueError("outputs: PGM (id 0) is always present")
    nxt = 3
    for d in norm:
        if d["id"] is None:
            while nxt in ids:
                nxt += 1
            d["id"] = nxt
            ids.add(nxt)
    norm.sort(key=lambda d: d["id"])
    byid = dict((o["id"], o) for o in cur)
    slugs = set()
    for d in norm:
        o = byid.get(d["id"])
        # Nom inchangé, ou libellé seul (même slug : « CLEAN » → « Clean ») : le flux aussi — un ancien
        # flux hors règle (shm_out_pgm) n'est pas renommé non plus (0.23.55).
        same = o and (o["name"] == d["name"] or output_slug(o["name"], d["id"]) == output_slug(d["name"], d["id"]))
        d["shm"] = o["shm"] if same else (hostname + "_" + output_slug(d["name"], d["id"]))
        sl = d["shm"][len(hostname) + 1:] if d["shm"].startswith(hostname + "_") else d["shm"]
        if sl in slugs or sl == "pvw":
            raise ValueError("outputs: duplicate stream name %r" % d["shm"])
        slugs.add(sl)
        if d["layers"] is None:
            d["layers"] = list(o["layers"]) if o and o.get("me", 1) == d["me"] else []
        d["layers"] = [k for k in me_layer_keys(params, d["me"]) if k in d["layers"]]
    pvw = body.get("pvw_base", cur_pvw) if "pvw_base" in body else cur_pvw
    if pvw in _NONE:
        pvw = None
    else:
        pvw = _int(pvw, None)
        if pvw not in ids:
            raise ValueError("pvw_base: unknown output %r" % (body.get("pvw_base"),))
    new = dict(params)
    new["outputs"] = [dict(id=d["id"], name=d["name"], shm=d["shm"], tally=d["tally"], layers=d["layers"],
                           **({"me": d["me"]} if n_mes(params) > 1 else {}))
                      for d in norm]
    new["pvw_base"] = pvw
    doc = dict(params.get("delays") or {}) if isinstance(params.get("delays"), dict) else {}
    doc["outputs"] = dict(list=[dict(id=d["id"], tally=d["tally"], layers=d["layers"]) for d in norm],
                          pvw_base=pvw)
    # Keyers sur la sortie 1 : leur booléen `clean` (cf. script.py) — le document des keyers suit.
    if isinstance(doc.get("keyers"), list):
        o1 = next((d for d in norm if d["id"] == OUTPUT_ID_CLEAN), None)
        doc["keyers"] = [dict(k, clean=("k%d" % (i + 1)) in (o1["layers"] if o1 else ())) if isinstance(k, dict) else k
                         for i, k in enumerate(doc["keyers"])]
    new["delays"] = doc
    # Forme : id et flux de chaque sortie, PVW oui/non. Le NOM seul n'en fait plus partie (0.23.55) :
    # même flux → libellé appliqué à chaud (moteur, NMOS, page Câbles), cf. control_action.
    # AUX (0.23.83) : la liste demandée (`body.auxes`) ; absente, celle d'avant. Ajouter ou retirer un
    # Aux est une forme (un flux) ; son nom, sa couleur, sa source de départ : à chaud / params seuls.
    aux_changed = False
    if "auxes" in body:
        new["auxes"], aux_changed = auxes_apply(body.get("auxes"), params, hostname)
        if not new["auxes"]:
            new.pop("auxes", None)
    # Programme d'un M/E publié (0.23.83) : `body.me_publish` = [{me, on, tally}] — on/off est une forme
    # (un flux <hôte>_me<k>), la couleur de tally non.
    if isinstance(body.get("me_publish"), list) and n_mes(params) > 1:
        raw = params.get("mes")
        lst = [dict(d) if isinstance(d, dict) else {} for d in (raw if isinstance(raw, list) else [])]
        while len(lst) < n_mes(params):
            lst.append({})
        for d in body["me_publish"]:
            k = _int((d or {}).get("me"), 0) if isinstance(d, dict) else 0
            if not 2 <= k <= n_mes(params):
                raise ValueError("me_publish: unknown me %r" % ((d or {}).get("me"),))
            if "on" in d:
                if _as_bool(lst[k - 1].get("publish", False)) != bool(d["on"]):
                    aux_changed = True
                lst[k - 1]["publish"] = bool(d["on"])
            if "tally" in d:
                if str(d["tally"]) not in AUX_TALLY:
                    raise ValueError("me_publish: tally %r" % (d["tally"],))
                lst[k - 1]["publish_tally"] = str(d["tally"])
        new["mes"] = lst
    shape = lambda outs, p: ([(o["id"], o["shm"]) for o in outs], p is not None)   # noqa: E731
    changed = shape(cur, cur_pvw) != shape(new["outputs"], pvw) or aux_changed
    # Le M/E d'une sortie (0.23.75) fait partie de la forme : la changer redéploie.
    changed = changed or ([(o["id"], o.get("me", 1)) for o in cur]
                          != [(o["id"], o.get("me", 1)) for o in new["outputs"]])
    return new, changed


# ─── ASSISTANT DE CONFIGURATION (0.23.56) ────────────────────────────────────────────────────
# POST /api/containers/<vmid>/control/setup — ce que l'assistant applique en UNE fois quand il faut
# redémarrer le script : structure (entrées, format, nombre de keyers et de DSK, genlock, attente
# d'alignement), couches (type, sources, URL — écrites dans le document persisté que le moteur relit
# au démarrage), forme des sorties (outputs_apply, mêmes règles que l'action « outputs »). Rien de
# NEUF n'est réglable ici : chaque clé existe déjà au déploiement ou par un endpoint du moteur ; le
# hook ne fait que les poser ENSEMBLE, parce que les couches d'une sortie dépendent du nombre de
# keyers (outputs_apply les valide contre la structure fusionnée).
# Sans redémarrage nécessaire : à chaud (POST /outputs), et la page pousse le reste par les endpoints
# habituels (/keyer/type, /dsk/N/web…). Le marqueur `setup_pending` (posé à la création, cf.
# manifeste `setup_wizard`) est retiré : le mélangeur est CONFIGURÉ.
SETUP_PENDING_KEY = "setup_pending"
LATENCY_MODES = ("fixed_1", "fastest")
HOT_SETUP_SINCE = (0, 23, 53)
_KEYER_TYPES = ("dve", "linear", "luma", "chroma", "pattern", "web")
_LAYER_URL_MAX = 2048
_MAX_INPUTS = 20
# Valeur effective d'une clé de structure absente des params (défauts du manifeste / du moteur).
_STRUCT_DEFAULTS = {"n_inputs": 2, "n_keyers": 1, "n_dsk": 1, "width": 1280, "height": 720, "fps": 25,
                    "scan": "p", "genlock": True, "align_budget": 1}
_STRUCT_OPTIONAL = ("chroma", "bit_depth", "colorimetry")


def _as_bool(v):
    if isinstance(v, str):
        return v.strip().lower() in ("1", "true", "yes", "on")
    return bool(v)


def setup_pending(params):
    """Le mélangeur attend-il sa première configuration ? Seul le marqueur de création le dit : un
    mélangeur sans ce champ (déployé avant l'assistant) est CONFIGURÉ."""
    return _as_bool((params or {}).get(SETUP_PENDING_KEY))


def _struct_value(key, v):
    """Valeur de structure validée (ValueError nommant la clé sinon)."""
    def num(lo, hi, cast=int):
        try:
            x = cast(v)
        except (TypeError, ValueError):
            raise ValueError("structure.%s" % key)
        if isinstance(v, bool) or not lo <= x <= hi:
            raise ValueError("structure.%s" % key)
        return x
    if key == "n_inputs":
        return num(1, _MAX_INPUTS)
    if key == "n_keyers":
        return num(1, _MAX_KEYERS)
    if key == "n_dsk":
        return num(0, _MAX_DSK)
    if key == "width":
        x = num(64, 7680)
        if x % 2:
            raise ValueError("structure.width")
        return x
    if key == "height":
        x = num(64, 4320)
        if x % 2:
            raise ValueError("structure.height")
        return x
    if key == "fps":
        x = num(1, 120, float)
        return int(x) if x == int(x) else x
    if key == "scan":
        if v not in ("p", "i"):
            raise ValueError("structure.scan")
        return v
    if key == "genlock":
        if not isinstance(v, bool):
            raise ValueError("structure.genlock")
        return v
    if key == "align_budget":
        return num(0, 4)
    if key == "chroma":
        if str(v) not in ("420", "422", "444"):
            raise ValueError("structure.chroma")
        return str(v)
    if key == "bit_depth":
        return num(8, 12)
    if key == "colorimetry":
        return str(v)[:16]
    raise ValueError("structure.%s: unknown key" % key)


def _mes_value(v):
    """`structure.mes` of the assistant (0.23.76) -> the `mes` param: a count (1-4) or a list of
    objects, M/E 1 first, {n_keyers (M/E 2..4: 1-4), pvw (bool)} — ValueError naming the field."""
    if isinstance(v, bool):
        raise ValueError("structure.mes")
    if not isinstance(v, list):
        n = _int(v, 0)
        if not 1 <= n <= _MAX_MES:
            raise ValueError("structure.mes")
        return n
    if not 1 <= len(v) <= _MAX_MES or any(not isinstance(d, dict) for d in v):
        raise ValueError("structure.mes")
    out = []
    for j, d in enumerate(v):
        e = {}
        if j and "n_keyers" in d:
            nk = _int(d.get("n_keyers"), 0)
            if isinstance(d.get("n_keyers"), bool) or not 1 <= nk <= _MAX_KEYERS:
                raise ValueError("structure.mes.%d.n_keyers" % (j + 1))
            e["n_keyers"] = nk
        if "pvw" in d:
            if not isinstance(d["pvw"], bool):
                raise ValueError("structure.mes.%d.pvw" % (j + 1))
            e["pvw"] = d["pvw"]
        # its program published as <hôte>_me<k> (0.23.83, M/E 2..4) and that stream's tally colour
        if j and "publish" in d:
            if not isinstance(d["publish"], bool):
                raise ValueError("structure.mes.%d.publish" % (j + 1))
            e["publish"] = d["publish"]
        if j and "publish_tally" in d:
            if str(d["publish_tally"]) not in AUX_TALLY:
                raise ValueError("structure.mes.%d.publish_tally" % (j + 1))
            e["publish_tally"] = str(d["publish_tally"])
        out.append(e)
    return out


def _mes_merge(prev, new):
    """New `mes` param: the assistant's fields over the previous entries (other fields of an entry —
    linked, dissolve_ms… — are kept); 1 M/E written as a count only if `mes` existed before."""
    if not isinstance(new, list):
        return new
    old = prev if isinstance(prev, list) else []
    return [dict(old[j] if j < len(old) and isinstance(old[j], dict) else {}, **e) for j, e in enumerate(new)]


def mes_shape(params):
    """What of the M/Es a RESTART decides (0.23.76): their number, the keyers and the PVW flag of each
    M/E k >= 2 (M/E 1: its keyers are `n_keyers`, its PVW `pvw_base`)."""
    n = n_mes(params)
    return [n] + [(me_layer_keys(params, k), _as_bool(_me_entry(params, k).get("pvw", False)),
                   _as_bool(_me_entry(params, k).get("publish", False)))
                  for k in range(2, n + 1)]


def _struct_effective(params, key):
    v = (params or {}).get(key)
    if v in (None, ""):
        v = _STRUCT_DEFAULTS.get(key)
    if key == "genlock":
        return _as_bool(v)
    if key == "scan":
        return "i" if str(v).strip().lower() == "i" else "p"
    if key in ("fps",):
        try:
            return float(v)
        except (TypeError, ValueError):
            return None
    try:
        return int(v)
    except (TypeError, ValueError):
        return v


def _layer_docs(raw, prev, n, n_inputs, fam):
    """Documents persistés des couches d'une famille (keyers ou dsks), dans l'ordre FINAL de
    l'assistant. Chaque entrée {from, type, input, key_input, url} : `from` = rang d'avant de cette
    couche (ses autres réglages — position, chroma… — la suivent), absent pour une couche nouvelle."""
    if raw is None:
        return None
    if not isinstance(raw, list) or len(raw) != n:
        raise ValueError("layers.%s: %d expected" % (fam, n))
    out = []
    for d in raw:
        if not isinstance(d, dict):
            raise ValueError("layers.%s: object expected" % fam)
        src = d.get("from")
        base = {}
        if src is not None:
            src = _int(src, -1)
            if not 0 <= src < len(prev) or not isinstance(prev[src], dict):
                src = None
            else:
                base = dict(prev[src])
        if "type" in d:
            t = str(d.get("type") or "").strip().lower()
            if t not in _KEYER_TYPES:
                raise ValueError("layers.%s.type" % fam)
            base["type"] = t
        for k in ("input", "key_input"):
            if k in d:
                i = _int(d.get(k), -1)
                if not 0 <= i < n_inputs:
                    raise ValueError("layers.%s.%s" % (fam, k))
                base[k] = i
        if "url" in d:
            u = str(d.get("url") if d.get("url") is not None else "").strip()
            if len(u) > _LAYER_URL_MAX:
                raise ValueError("layers.%s.url" % fam)
            base["url"] = u
        out.append(base)
    return out


def setup_apply(body, params, ctx):
    """Configuration de l'assistant → résultat du hook (cf. en-tête). Lève PermissionError sans le
    droit de déployer, ValueError (message = code) sur une demande refusée — rien n'est appliqué."""
    if not ctx.get("can_deploy"):
        raise PermissionError("containers.deploy")
    hostname = ctx.get("hostname") or ""
    first = setup_pending(params)
    merged = dict(params)
    # La TRANSITION n'est plus un réglage de création (retour de Cyril, 30/10 : « c'est de
    # l'exploitation de dire si on veut un mix ou un wipe ») : elle se règle dans la rubrique
    # Transitions. Refus NOMMÉ plutôt qu'un champ ignoré en silence.
    if "preset_mode" in body:
        raise ValueError("preset_mode: set in operation (/preset)")
    # Délai par défaut (0.23.57, « sources synchrones ») : réglage d'exploitation À CHAUD (/latency),
    # persisté ici ; la page le pousse ensuite au moteur. Jamais un redémarrage.
    if "latency_mode" in body:
        lm = str(body.get("latency_mode") or "").strip().lower()
        if lm not in LATENCY_MODES:
            raise ValueError("latency_mode")
        merged["latency_mode"] = lm
    st = body.get("structure") or {}
    if not isinstance(st, dict):
        raise ValueError("structure: object expected")
    for k, v in st.items():
        if k == "mes":                  # several M/Es (0.23.76): their number, keyers and PVW — a restart
            mv = _mes_value(v)
            if mv != 1 or "mes" in params:
                merged["mes"] = _mes_merge(params.get("mes"), mv)
            continue
        merged[k] = _struct_value(k, v)
    if merged.get("scan") == "i" and int(merged.get("height") or 0) != 1080:
        raise ValueError("structure.scan: interlaced is 1080 only")
    struct_changed = any(_struct_effective(params, k) != _struct_effective(merged, k) for k in _STRUCT_DEFAULTS) \
        or any(k in st and params.get(k) != merged.get(k) for k in _STRUCT_OPTIONAL) \
        or mes_shape(params) != mes_shape(merged)
    keys = layer_keys(merged)
    nk = sum(1 for k in keys if k[0] == "k")
    nd = len(keys) - nk
    n_in = _struct_effective(merged, "n_inputs")
    doc = dict(params.get("delays") or {}) if isinstance(params.get("delays"), dict) else {}
    lay = body.get("layers") or {}
    if not isinstance(lay, dict):
        raise ValueError("layers: object expected")
    kdocs = _layer_docs(lay.get("keyers"), list(doc.get("keyers") or []), nk, n_in, "keyers")
    ddocs = _layer_docs(lay.get("dsks"), list(doc.get("dsks") or []), nd, n_in, "dsks")
    # Keyers of M/E 2..n (0.23.76): `layers.mes` = [{keyers: [...]}] from M/E 2, same rules.
    prev_mes = list(doc.get("mes") or []) if isinstance(doc.get("mes"), list) else []
    mdocs = None
    if lay.get("mes") is not None:
        raw = lay["mes"]
        if not isinstance(raw, list) or len(raw) != n_mes(merged) - 1:
            raise ValueError("layers.mes: %d expected" % (n_mes(merged) - 1))
        mdocs = []
        for j, d in enumerate(raw):
            k = j + 2
            prev = prev_mes[k - 1] if k - 1 < len(prev_mes) and isinstance(prev_mes[k - 1], dict) else {}
            mdocs.append(_layer_docs((d or {}).get("keyers") if isinstance(d, dict) else None,
                                     list(prev.get("keyers") or []), len(me_layer_keys(merged, k)), n_in,
                                     "mes.%d.keyers" % k))
    web_max = _int(merged.get("web_layers_max"), 2) if merged.get("web_layers_max") not in (None, "") else 2
    if kdocs is not None or ddocs is not None or mdocs is not None:
        pages = sum(1 for d in (kdocs or []) + (ddocs or []) + [x for m in (mdocs or []) for x in (m or [])]
                    if d.get("type") == "web" and d.get("url"))
        if pages > web_max:
            raise ValueError("layers: %d web pages, %d allowed" % (pages, web_max))
    merged.pop(SETUP_PENDING_KEY, None)
    want = dict(body)
    if "outputs" not in want:
        cur, cur_pvw = effective_outputs(hostname, merged)
        want["outputs"] = [dict(id=o["id"], name=o["name"], tally=o["tally"], layers=o["layers"],
                                **({"me": o["me"]} if "me" in o else {})) for o in cur]
        want.setdefault("pvw_base", cur_pvw)
    new, out_changed = outputs_apply(want, merged, hostname)
    renamed = _renamed_outputs(params, new, hostname)
    if renamed and not hot_rename_supported(params):
        out_changed = True
    # Moteur sans POST /outputs (avant 0.23.53) : un « à chaud » échouerait et l'orchestrateur
    # redéploierait SANS confirmation — on le traite donc comme un redémarrage, confirmé.
    old_engine = _version_tuple(params.get("plugin_version")) < HOT_SETUP_SINCE
    restart = bool(struct_changed or out_changed or old_engine)
    if restart:
        # Le moteur relit les couches au démarrage : on les écrit dans le document persisté.
        doc = dict(new.get("delays") or {})
        if kdocs is not None:
            doc["keyers"] = kdocs
        if ddocs is not None:
            doc["dsks"] = ddocs
        if mdocs is not None:
            lst = [dict(d) if isinstance(d, dict) else {} for d in prev_mes][:n_mes(merged)]
            while len(lst) < n_mes(merged):
                lst.append({})
            for j, kd in enumerate(mdocs):
                if kd is not None:
                    lst[j + 1]["keyers"] = kd
            doc["mes"] = lst
        new["delays"] = doc
        # Première configuration : rien n'est encore à l'antenne (non câblé), on ne fait pas confirmer.
        if not first and body.get("confirm") is not True:
            raise ValueError("confirm_required")
        return {"params": new, "hot_endpoint": None, "hot_body": None, "redeploy": True, "restart": True}
    hot = {"outputs": [dict(id=o["id"], tally=o["tally"], layers=o["layers"]) for o in new["outputs"]],
           "pvw_base": new["pvw_base"]}
    for d in hot["outputs"]:
        if d["id"] in renamed:
            d["name"] = renamed[d["id"]]
    res = {"params": new, "hot_endpoint": "/outputs", "hot_body": hot, "restart": False}
    if renamed:
        res["refresh_wiring"] = True
    if new.get("auxes"):
        hot["auxes"] = [dict(id=a["id"], name=a["name"], tally=a["tally"]) for a in new["auxes"]]
        if [(a["id"], a["name"]) for a in effective_auxes("", params)] != [(a["id"], a["name"]) for a in new["auxes"]]:
            res["refresh_wiring"] = True
    pubs = me_pub_ports("", new)
    if pubs:
        hot["me_publish"] = [dict(me=k, tally=col) for k, _s, col in pubs]
    return res
