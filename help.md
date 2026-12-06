# Mélangeur

Mélangeur vidéo broadcast : N entrées (1 à 20 ; un pupitre ATEM n'adresse que celles couvertes par ses boutons de bus, 8 sur la plupart des modèles), 1 à 4 sorties programme (**PGM** toujours, **CLEAN** et d'autres au choix) et un **PVW** optionnel, transitions cut/dissolve/wipe via T-bar ou commande directe, 1 à 4 keyers amont et 0 à 2 DSK aval (dve, linear, luma, chroma, motif ou page web). Pilotable depuis la rubrique **Composition** et depuis un pupitre ATEM ou Skaarhoj.

## Assistant de configuration

Un mélangeur **créé** depuis le formulaire de création s'ouvre, la première fois, sur son
**assistant** (pour qui a le droit de déployer ; les autres voient « en attente de configuration »).
On le rouvre ensuite par **⚙ → Assistant de configuration**. Un mélangeur déployé avant cet assistant
compte comme configuré : ni ouverture automatique, ni bandeau.

Le **schéma** est l'interface : entrées → BGD A/B → transition → sorties sur la ligne du bas, keyers et
DSK empilés au-dessus, leurs sources prises directement aux entrées. Touchez un élément pour le régler :
entrées et format, keyers (1 à 4) et DSK (0 à 2) de tout type, page web comprise, sorties
(1 à 4 : couches, tally, base du PVW, PVW oui/non), pupitre ATEM et tally (« Configurer maintenant »
ou « Plus tard » ; touche MACRO de Shift au-delà de 8 entrées). Un fil guidé accompagne la première
fois : les étapes en pastilles sur la ligne du titre (on saute à l'une d'elles d'un toucher), un bandeau
au-dessus du schéma avec les actions de l'étape, et le bloc concerné encadré — rien ne couvre le schéma.
Il se saute. Le câblage des sources reste dans la page **Câbles**.

La **transition** est dessinée sur le schéma, puisque c'est le chemin du signal, mais elle ne se règle
pas dans l'assistant : mix ou wipe, durée et volets relèvent de l'exploitation (rubrique
**Transitions**). Le mélangeur part avec ses défauts.

**Sources synchrones ?** Le panneau des entrées explique ce réglage : une source synchrone (même
référence PTP) arrive à temps pour le **délai par défaut** ; une source qui ne l'est pas (HF, liaison,
traitement extérieur) arrive plus tard et passe avec son image précédente tant qu'elle n'est pas rangée
dans un **groupe de délai**. L'encart montre les groupes et les entrées mesurées en retard, règle le
délai par défaut à chaud (« Fixe, 1 image », le défaut, ou « Au plus rapide ») et renvoie à l'onglet
**Entrées & délais** pour les groupes. En exploitation, un bandeau « Sources non synchrones ? » le
signale aussi dès qu'une entrée sans groupe reste en retard plus de 3 s ; il s'efface après 10 s à
l'heure, ou dès qu'elle est rangée dans un groupe. Mesure en mode tranche seulement. États de macro :
`latency_mode`, `unsync_count`.

Rien ne part avant **Appliquer**. Les réglages marqués **↻** redémarrent le script (entrées, format,
nombre de keyers ou de DSK, genlock, sorties ajoutées, retirées ou qui changent de flux, PVW) : c'est un
**redéploiement**, jamais une recréation, et en service il est **confirmé** (« l'antenne sera coupée
quelques secondes »). Le reste s'applique à chaud. L'assistant n'ajoute aucun réglage : tout ce qu'il
règle reste pilotable par les endpoints et les macros habituels — `POST
/api/containers/<vmid>/control/setup` (droit de déployer) ne fait que poser ensemble ce qui redémarre.

## Opérations disponibles

- **Cut** : bascule instantanée PVW → PGM
- **Auto** : transition automatique de durée configurable (dissolve, additif ou wipe selon le préréglage)
- **T-bar** : fondu manuel PGM ↔ PVW
- **Keyers amont** : 1 à 4 incrustateurs dans le M/E (dve, linear fill + key, luma, chroma, motif), chacun avec ON AIR, AUTO, masque et position
- **DSK** : 0 à 2 incrustateurs aval, au-dessus de tout, avec CUT, AUTO et TIE ; l'ancien habillage HTML est le DSK 1 de type page web

Les **touches** du pupitre ont une **taille fixe** : sur un grand écran elles ne s'étirent pas (la place
en trop reste vide à droite), sur un petit elles ne se serrent pas — la transition suivante, durée |
AUTO | CUT et les keyers passent à la ligne. Les rangées de **sources** (BGD A, BGD B, rangées des
keyers) ne passent pas à la ligne : quand toutes les entrées ne tiennent pas, la rangée en montre ce
qu'elle peut moins une, et une touche **SHIFT** au bout passe aux suivantes. Elle reste enfoncée sur
les pages suivantes, revient à la première après la dernière, et affiche la page montrée (« 9-16 »).
Toutes les rangées sont à la même page, colonnes alignées. Si l'entrée à l'antenne (BGD A) ou en
préparation (BGD B) est sur une page masquée, le SHIFT de sa rangée prend la teinte du bus (rouge,
vert ; ambre pour la source d'un keyer). Ce SHIFT est celui de l'écran : il ne touche ni le moteur, ni
le pupitre ATEM, ni les macros — chaque poste a sa page.

Un **volet** dont la forme vient de changer n'est pas toujours prêt : son champ se calcule en tâche
de fond (jusqu'à 0,26 s en 1080p pour un cœur). L'AUTO, ou le premier geste de la T-bar, **attend** alors
qu'il soit prêt, 0,3 s au plus, pendant que le PGM continue de sortir normalement ; au-delà, la
transition part en **fondu**. Ces attentes sont comptées dans `/state.wipe_waits` et sur `:8080`.

Pendant une transition (AUTO ou T-bar), les bus **BGD A** et **BGD B** restent **chauds** : A remplace
la source qui sort, B celle qui entre, à l'image suivante, sans arrêter la transition ni déplacer la
T-bar. En fin de transition, le PVW reprend la dernière source choisie sur A. Si la transition ne porte
que des keyers, A coupe le fond dessous et la transition des keyers continue.

## Volets (Wipe)

Choisir **Wipe** dans le bloc transition fait apparaître les formes et, dans le panneau
**Transitions**, les réglages du volet.

- **Formes** : linéaire, iris, boîte, losange, étoile, cœur, horloge (balayage autour du centre).
  Horizontal, vertical et diagonal sont des volets **linéaires** à angle prédéfini (0°, 90°, 45°).
- **Angle** (0 à 360°) : direction d'un volet linéaire ; rotation d'une forme.
- **Centre X / Y** : centre des formes et pivot du linéaire.
- **Symétrie** : un linéaire part du centre vers les deux bords (porte coulissante) ; l'horloge
  balaie dans les deux sens à la fois.
- **Répétition** : N bandes balayées ensemble (stores) pour un linéaire, grille de N × N formes
  pour les autres.
- **Bordure** : largeur, **couleur**, et deux douceurs : **interne** (bord côté source qui part)
  et **externe** (bord côté source qui arrive). Avec une bordure, ces deux douceurs remplacent la
  douceur du volet.
- **NORM / N/R / REV** : sens normal, alterné après chaque volet, ou inverse. Une forme en REV se
  referme : la nouvelle source arrive par l'extérieur. En N/R, la lettre du prochain sens est
  allumée dans la touche.

Forme, angle, centre, symétrie, répétition et sens sont **figés au départ** d'un volet ; douceur
et bordure agissent aussi sur le volet en cours. Au début du volet l'image est entièrement la source
qui part, à la fin entièrement celle qui arrive, quels que soient les réglages. Le préréglage de
transition (type, réglages du volet) survit à un redéploiement depuis la version 0.23.44.

### Volets composés

Un volet composé combine deux volets complets (chacun avec tous ses réglages) :

- **union** : la nouvelle source apparaît là où l'un OU l'autre volet l'a découverte ;
- **intersection** : là où les DEUX l'ont découverte ;
- **décalage** : le second volet part plus tard (décalage en fraction de la durée), **ronge** ce
  que le premier a découvert jusqu'à une **profondeur** donnée, puis se retire — la transition
  finit toujours sur la nouvelle source.

Les volets composés sont rangés **sous un nom**, propres à chaque mélangeur, et survivent à un
redéploiement. Une macro les rappelle par leur nom (« Volet composé : rappeler ») ; un keyer motif
peut prendre la forme d'un volet composé. REV et N/R inversent les deux volets à la fois.

**Éditeur** (panneau **Transitions**, en mode Wipe) : la bibliothèque du mélangeur en vignettes
animées — toucher une vignette l'ouvre dans l'éditeur, « Nouveau volet composé » en crée un. Le
panneau s'élargit : **volet 1** à gauche, **résultat** au milieu, **volet 2** à droite, chacun avec
son aperçu, sa forme, symétrie, REV, ses rotatifs et sa couleur de bordure. Sous le résultat, la
**chronologie** montre la course des deux volets sur la durée : en décalage, la poignée du bas règle
le départ du second volet, celle du haut sa profondeur (au doigt, à la souris ou aux flèches).
L'éditeur travaille sur un brouillon : **Enregistrer** le range sous son nom, **Prochaine
transition** en fait le prochain volet, **Supprimer** le retire. Au pupitre, la touche « Composé :
nom » rappelle qu'un volet composé est choisi ; choisir une forme simple le remplace.

**Bibliothèque commune** (0.23.54) : en plus des volets propres à chaque mélangeur, l'installation
tient une bibliothèque de volets composés **partagée par tous les mélangeurs**. Sous les vignettes
« Dans ce mélangeur », le groupe « Bibliothèque commune » les montre ; toucher une vignette la
choisit, puis **Prochaine transition** la copie dans ce mélangeur et en fait le prochain volet,
**Copier dans ce mélangeur** la copie seulement, **Supprimer de la bibliothèque** la retire. Dans
l'éditeur, **Verser dans la bibliothèque** y range le volet **tel qu'enregistré** dans ce mélangeur
(pas le brouillon en cours ; un nom déjà pris se remplace sur confirmation). Un rappel fait une
**copie**, jamais un lien : un volet retiré de la bibliothèque reste dans les mélangeurs qui l'ont
rappelé (sa vignette porte alors « Retiré » ; une copie encore présente porte « Biblio. »). Un volet
local de même nom et différent n'est jamais écrasé : le rappel est refusé. Tout opérateur peut
verser, rappeler et supprimer ; une macro (« Volet composé : rappeler de la bibliothèque commune »)
et Ember+ rappellent aussi. Les volets déjà présents dans un mélangeur ne sont pas versés
automatiquement.

## Sorties

De **1 à 4 sorties programme** (0.23.53), plus un **PVW** optionnel. Toutes partagent le fond, la
transition et l'état des couches (keyers et DSK à l'antenne ou non) ; **chaque sortie choisit ses
couches**, composées dans l'ordre de la pile (keyers, puis DSK). Les couches communes à plusieurs
sorties ne sont calculées qu'une fois.

| Sortie | Flux | Par défaut |
|--------|------|------------|
| PGM (toujours là, slot NMOS 0) | `<hostname>_pgm` | toutes les couches, compte pour le tally |
| CLEAN (slot 1) | `<hostname>_clean` | aucune couche (les keyers réglés « CLEAN » ; un DSK peut désormais y aller) |
| autres (slot 3 et suivants) | `<hostname>_<nom>` | aucune couche |
| PVW (slot 2, optionnel) | `<hostname>_pvw` | état d'après la prochaine transition de **sa sortie de base** |

Réglages, rubrique **Sorties** du panneau ⚙ :

- **à chaud** : la matrice couches × sorties, la ligne **Tally** (la sortie compte-t-elle pour le
  tally du mélangeur ?) et la sortie de base du PVW. Endpoint `POST /outputs` :
  `{"output": id, "layer": "k1" | "d1", "on": bool}`, `{"output": id, "tally": bool}`,
  `{"pvw_base": id}` ; actions de macro « Sortie : une couche… », « Sortie : compte pour le
  tally », « PVW : sortie de base » ; état `/state.outputs`, `/state.pvw_base`.
- **↻ redéploiement** (l'antenne est coupée quelques secondes) : ajouter, renommer ou retirer une
  sortie, ajouter ou retirer le PVW. Le nom donne le flux (`<hostname>_<nom>`, sans accents) ;
  renommer ou retirer une sortie **débranche** ceux qui la lisaient : la page les liste avant de
  confirmer. Route `POST /api/containers/<vmid>/control/outputs` (`confirm: true` exigé).
- **à chaud aussi, le libellé seul** (0.23.55) : un nouveau nom qui garde le même flux (« CLEAN » →
  « Clean », accents, casse) s'applique sans coupure — mélangeur, interface et libellé du sender
  NMOS. Même route, sans confirmation.

Une couche ajoutée au redéploiement (keyer ou DSK de plus) va sur la seule sortie de base du PVW.
Un mélangeur déployé avant 0.23.53 garde ses trois sorties, leurs flux et leurs slots NMOS.

## DSK (keyers aval) et couches web

Le nombre de DSK se choisit au déploiement (**Nombre de DSK**, 0 à 2, défaut 1). Comme sur un ATEM, un
DSK est composé **après** la transition du fond, **au-dessus de tous les keyers** (DSK 1 dessous), et
**jamais** sur la sortie `_clean`, prélevée avant lui. Il a les mêmes types et réglages qu'un keyer
(page web comprise), et ses propres gestes, dans la rangée **DSK** du pupitre :

- **CUT** (ON AIR) : coupe sèche ;
- **AUTO** : fondu (ou volet) sur sa propre durée ;
- **TIE** : lié, il entre ou sort avec la prochaine transition du fond (CUT, AUTO, T-bar).

Le PVW le montre dans son état d'après la prochaine transition : à l'antenne et non lié, il y est ;
lié, il en sort (ou y entre). Ses entrées sont au tally quand il est à l'image. Son état d'antenne et
ses réglages survivent au redéploiement ; le lien (TIE), non.

**Type page web** (keyers et DSK) : une page HTML rendue dans le conteneur sert de fill (sa couleur) et
d'alpha (sa transparence) ; masque, taille, position, découpe et transitions s'y appliquent comme à un
linear. Un seul navigateur, un onglet par couche web ayant une URL ; leur nombre est limité (**2** par
défaut, réglage `web_layers_max`) et une page de trop est refusée avec un message. Seul le rectangle
non transparent de la page est composé.

**Habillage d'avant 0.23.52** : c'est le DSK 1, de type page web. `overlay_url`, `overlay_enabled`,
`POST /overlay`, `POST /config` (overlay_*), `GET /preview.png`, `/state.overlay_*` et l'action de macro
« Habillage (DSK 1) » continuent de marcher, sur lui. Un mélangeur déployé sans `n_dsk` a un DSK 1 web
avec l'URL et l'état de son habillage.

Endpoints : `/dsk/<n>/<geste>` ou `/dsk/<geste>` avec `dsk` (à partir de 1) ou `idx` (à partir de 0)
dans le corps — `cut`, `auto`, `tie`, `settings`, `type`, `input`, `transform`, `mask`, `key`, `rate`,
`chroma`, `pattern`, `web` ; aperçu `GET /dsk/<n>/preview.png`. État : `/state.dsks`.

Pupitre ATEM : une touche DSK **non affectée** à un keyer (Réglages → Pupitres → ATEM) pilote le DSK de
même numéro du mélangeur (CUT, AUTO, TIE, et leurs voyants) ; affectée, elle pilote ce keyer.

## Keyers amont

Le nombre de keyers se choisit au déploiement (**Nombre de keyers**, 1 à 4, défaut 1). Comme les
USK d'un ATEM, ils sont **dans le M/E** : composés sur le fond, au-dessus de la transition du fond,
sous les DSK ; le keyer 1 est en dessous, le keyer 4 au-dessus. Ils n'apparaissent sur `_clean` que
réglés pour (rubrique **Sorties**).

Les **rotatifs** des keyers (seuil, gain, tolérances, masque, X / Y / taille, bordure, durée et douceur
de l'AUTO), comme la douceur du volet, sont ceux de toute l'interface : glisser (au doigt ou à la
souris), **Maj** pour le réglage fin, molette (un cran = un pas), flèches, double-clic ou **↺** pour
la valeur par défaut. La valeur part au moteur au relâcher et à chaque cran.

Chaque keyer a son **type** :

| Type | Alpha | Entrées |
|------|-------|---------|
| **DVE** | uniforme : l'image est réduite et placée, avec bordure, sans découpe | une source |
| **Linear** | la luminance du **key**, pleine échelle (0 = transparent, max = opaque) — la paire `stills` / `stills_key` du plugin Stills | fill + key |
| **Luma** | la luminance du **fill**, échelle studio (16 = transparent, 235 = opaque) | une source |
| **Chroma** | la **couleur** du fill : transparent près de la couleur de clé (vert `#00b140` par défaut) | une source |
| **Motif** | une **forme** générée (barres, diagonale, iris, cœur, boîte) posée sur l'écran | une source |

Découpe (linear, luma) : **inverser**, **seuil** (en dessous : transparent) et **gain** (pente) —
alpha = (key − seuil) / (1 − seuil) × gain, borné à [0, 1]. Le key d'un linear est toujours lu **à
la même image que son fill**, même si les deux entrées sont dans des groupes de délai différents.

Chroma : **couleur de clé** (sélecteur, ou Vert / Bleu d'un appui), **tolérance** (distance à la
clé, dans le plan de chrominance, en dessous de laquelle tout est transparent), **douceur** (largeur de
la rampe jusqu'à l'opaque), **débordement** (retire du fill la part de la couleur de clé : la frange
verte d'une chevelure redevient neutre) et **inverser**. La couleur est convertie avec la colorimétrie
déclarée du conteneur ; si elle ne l'est pas, BT.709 est supposé et l'interface le signale.

Motif : **forme** (les formes du volet), **taille** (0 = rien, 1 = tout l'écran pour un
motif centré), **position X / Y** du centre, **douceur** du bord (rampe intérieure), **angle**,
**répétition** (grille de N × N motifs, N barres pour le linéaire), **inverser** (garder le dehors)
et une **bordure** de couleur autour du motif, posée sous le fill : largeur, couleur, douceur
interne (côté fond) et externe (côté fill, qui remplace alors la douceur du motif). La forme est posée en coordonnées d'**écran** : avec un fly, elle découpe le fill
là où il se trouve.

Coût indicatif en 1080p 4:2:2 8 bits, un keyer plein cadre, un cœur : motif ≈ 3 ms par image (≈ 8 ms
pendant un fondu). Chroma, linear et luma passent par un noyau C (0.23.73, image bobi-compute ≥ 0.85) :
découpe et composite en une passe, environ trois fois moins cher que le calcul numpy d'avant pour le
chroma, deux fois pour le linear — mesure de référence au banc à venir. Sur une image plus ancienne, le
calcul numpy reste utilisé (chroma ≈ 9 à 12 ms, plus en 10 bits avec débordement) et `/state.mvk_key`
vaut `false`.

Pour tous les types : **masque** (fractions retirées à gauche, à droite, en haut, en bas) et
**fly** (position X/Y, taille).

Mise à l'antenne, trois façons :
- **ON AIR** : coupe sèche, keyer par keyer ;
- **AUTO** du keyer : fondu sur sa propre **durée AUTO**, indépendant de la transition du fond ;
- **avec la transition** : voir ci-dessous.

Les réglages des keyers (type, entrées, masque, fly, découpe, clé chroma, motif, durée AUTO) survivent à un
redéploiement ; l'état d'antenne, non.

Au pupitre (onglet **Exploitation**), chaque keyer a une ligne compacte : type, ON AIR, AUTO,
Clean, et **Régler**, qui ouvre ses réglages dans le **panneau latéral** (bouton **Réglages** ;
sur iPad, le panneau passe par-dessus le pupitre et se ferme en touchant le voile ou en glissant
vers la droite). Les boutons **Fill** / **Key** de la ligne affichent, pour ce poste, une rangée
de sources du keyer, comme BGD A / B ; elles sont masquées par défaut.

Dans le panneau : **Copier les réglages** / **Coller** recopie un keyer sur un autre (même
d'un autre mélangeur ouvert dans le navigateur), sans jamais toucher à l'antenne ; les
**sauvegardes** rangent un réglage sous un nom, propre à ce mélangeur (32 au plus), et se
rappellent sur n'importe quel keyer — aussi par macro (« Keyer : rappeler une sauvegarde »).

### Placement DVE (surface)

Dès qu'une couche (keyer ou DSK) est de type **DVE**, le panneau affiche **Placement DVE** : un cadre au
format de la sortie où chaque DVE est un rectangle, la couche réglée au panneau en évidence. Ce sont
les gestes de **tous les éditeurs** (mur multiview, PiP, Split…) :

- **toucher** un DVE le sélectionne et l'ouvre au panneau ; **Maj** ou **Ctrl/⌘ + clic** en ajoute ou
  en retire (au doigt : bouton **Sélection multiple**, qui permet aussi de tracer un **rectangle de
  sélection** en glissant dans le vide) — la **référence** est le dernier touché ;
- **glisser** déplace la sélection, bornée **en groupe** ; le centre d'une image reste dans le cadre
  (elle peut en sortir de moitié, comme au moteur) ;
- **coin bas-droit** : taille au **format de la source**, coin haut-gauche fixe, jamais au-delà du plein
  cadre ; **Alt** (au doigt : **Depuis le centre**) agrandit autour du centre ;
- **Aimant** aux bords et au centre du cadre et aux autres DVE ; **Aligner**, **Taille** (même largeur /
  hauteur / taille que la référence), **Distribuer** (3 au moins) ;
- **flèches** : 1 pixel de la sortie (Maj : 10) ; **annuler / rétablir**, **copier / coller** (les
  réglages du keyer, comme « Copier les réglages ») — au clavier ou par la barre **Édition**.

Correspondance exacte avec le moteur : X / Y sont le **centre** de l'image placée et la taille sa
largeur rapportée à la sortie (l'image garde le format de sa source). Pendant un geste, la position est
envoyée au mélangeur à chaud (au plus dix fois par seconde) ; au relâcher, chaque couche déplacée est
validée par le même réglage que les rotatifs **X / Y / Taille**, enregistré : il survit au
redéploiement. Les rotatifs suivent la surface, et la surface suit les rotatifs, les macros et les
autres postes.

## Cible des transitions (BGD / KEY n)

Un **Take**, un **Auto** ou le **T-bar** agissent sur le **fond** (bascule PVW→PGM, « BGD ») et/ou
sur chacun des **keyers** ciblés (« KEY 1 » … « KEY 4 », qui basculent on/off) — tous ensemble,
dans la même transition. Par défaut seul BGD est ciblé ; cibler un keyer permet de faire entrer
une incrustation en même temps qu'un cut de fond, ou de la faire disparaître seule sans toucher
au programme.

Compatibilité : un appel sans numéro de keyer (`/keyer/input`, `/keyer/active`,
`/keyer/transform`, l'action de macro « Keyer : bascule », le bouton KEYER TOGGLE) vise le keyer 1,
et `/state.keyer` le publie.

## Câblage et synchronisation

Câbler les N sources depuis la page **Câbles**. Le changement de source se fait **à chaud**. La cadence de sortie se verrouille 1:1 sur une **entrée de référence** configurable (`sync_ref`, défaut : la 1ʳᵉ entrée) — indépendante de la sélection PGM/PVW, donc stable à la commutation. Les autres entrées sont alignées par horodatage ; si la référence disparaît, le mélangeur passe en cadence libre sans couper le programme.

## Pilotage ATEM

Le mélangeur peut être piloté depuis un pupitre Blackmagic ATEM. Configurer dans **Réglages → Pupitres ATEM** : affecter l'IP du pupitre au conteneur mélangeur.

| Geste pupitre | Action |
|---------------|--------|
| Bus Program | Cut direct sur l'entrée |
| Bus Preview | Prépare l'entrée en preview |
| CUT | Coupe sèche PVW→PGM |
| AUTO | Transition automatique |
| T-bar | Crossfade manuel |

Les touches KEY ON AIR, Next Transition (BKGD, KEY n), MIX / WIPE et DSK (CUT, AUTO, TIE) du pupitre
sont décodées par le service ATEM, et leur état revient au pupitre.

## Tally

Le mélangeur peut **émettre le tally** PGM/PVW (réglage `tally_emit`, panneau ⚙ du conteneur) sur un niveau de Tally, diffusé aux équipements via TSL 5.0 (Réglages → Protocoles → TSL). Les sources sont identifiées par les ports du projet.

Le rouge (« au PGM ») vient des sorties qui **comptent pour le tally** (ligne Tally de la rubrique
Sorties ; par défaut le PGM seul) : une source à l'image sur l'une d'elles est allumée. En
propagation, une sortie à l'antenne en aval remonte SES sources (liste `tally.outputs` du moteur).

## Mode tranche (latence réduite)

Le mélangeur peut composer et publier ses trois sorties **bande par bande** au lieu d'attendre la trame complète (mode tranche MXL). Sur une chaîne dont l'amont et l'aval sont aussi en mode tranche, l'étage mélangeur n'ajoute plus ~1 image de latence de traversée.

- **Opt-in** : paramètre `slice_mode` au déploiement (désactivé par défaut — comportement historique strictement inchangé). `slice_lines` règle la hauteur de bande (défaut 36 lignes).
- Conditions : genlock actif et sources progressives ; en entrelacé, le chemin classique s'applique.
- Le rendu bandé est identique au rendu plein (mêmes images, octet pour octet).
- Garde-fous intégrés : la sortie n'est **jamais en retard** (budget de trame dur ; une entrée trop lente est figée sur sa dernière image complète pour cette trame seulement) ; une source **chroniquement en retard** est signalée dans les métriques, avec le conseil d'insérer un délai d'1 image (plugin Délai) sur cette entrée.

## Plusieurs M/E (moteur, 0.23.75)

Paramètre `mes` : absent = **1 M/E**, le mélangeur d'avant, inchangé (mêmes actions, mêmes états, mêmes
flux). `mes: 2` (un nombre, 1 à 4) ou une liste d'objets, M/E 1 d'abord : `n_keyers` (1 à 4 ; celui du
M/E 1 reste le `n_keyers` général), `pvw` (PVW publié : vrai par défaut pour le M/E 1 seulement),
`linked`, `dissolve_ms`. Changer le nombre de M/E ou de keyers d'un M/E = **redéploiement**.

- Tous les M/E partagent les entrées, le format et les groupes de délai. Chacun a ses bus BGD A/B,
  sa transition et sa T-barre, ses keyers, son NEXT TRANSITION, sa durée d'AUTO et son PVW
  (flux `<hôte>_me<k>_pvw`).
- **Sorties** : chaque sortie programme porte `me` (1 par défaut) et choisit ses couches parmi les
  keyers de ce M/E (`k1`…) ; les DSK (`d1`, `d2`) ne vont que sur les sorties du M/E 1 (refus
  `dsk_me1_only`). Une sortie sans nom d'un M/E k s'appelle « ME<k> PGM » (flux `<hôte>_me<k>_pgm`) ;
  le PGM d'un M/E n'est publié en flux que si une sortie le prend. Le PVW du M/E 1 se base sur une
  sortie du M/E 1.
- **Ré-entrée** : la source `"me<k>"` (bus PGM/PVW, fill et key des keyers et des DSK) est le programme
  du M/E k : son fond et tous ses keyers visibles, jamais un DSK. Une sélection qui fermerait une
  boucle est refusée (409 `me_cycle`, la boucle nommée dans `params.cycle`), rien n'est appliqué ;
  l'ordre de calcul (`me_order` dans `/state`) suit chaque changement accepté, figé à chaque image.
- **Prise liée** : `POST /me/linked {me, linked}` (persisté). CUT ou AUTO sur un M/E lié part sur
  tous les M/E liés, au même instant donc sur la même image ; chaque AUTO garde sa durée
  (`duration_ms` du corps : celle du M/E visé ; 0 = CUT pour tous). `/take {me: [1, 2]}` groupe
  explicitement (la durée du corps vaut alors pour toutes).
- **Macros** : toute action de M/E prend `me` (1 à 4, 1 par défaut) ; états `me.<k>.pgm`, `me.<k>.pvw`,
  `me.<k>.on_air` (visible sur une sortie qui compte pour le tally, ré-entrées comprises),
  `me.<k>.linked`, `n_mes` ; `pgm` reste celui du M/E 1. `/state.mes` (à partir de 2 M/E) donne le
  document complet de chaque M/E ; `loop_timing.mes_ms` le temps de chaque M/E sur la boucle PGM.
- Pas encore (étapes suivantes) : le tally vert à travers les ré-entrées, le pupitre ATEM par M/E, les
  aperçus web des keyers d'un M/E k.

## Plusieurs M/E : l'exploitation (0.23.76)

- **Le pupitre complet vise un M/E** : bus, keyers, T-barre, transition et panneau de réglages. Le
  bouton « Régler ce M/E » ou l'onglet d'un M/E l'y amène. Le choix est retenu par le poste.
- **2 M/E** : l'autre M/E est un banc compact, dans l'ordre du signal (M/E 2 au-dessus, M/E 1
  dessous, DSK en bas). Il a ses bus PGM/PVW, sa transition suivante, ses keyers à l'antenne, LIÉ,
  AUTO (à sa durée) et CUT. **3 ou 4 M/E** : des onglets, allumés « ON » pour un M/E à l'antenne.
- **Sources** : les entrées, puis « M/E k » (tirets d'accent). Une touche grisée fermerait une boucle :
  le clic est refusé et le message nomme la boucle.
- **SHIFT** : une page par M/E. Toutes les rangées d'un M/E sont à la même page.
- **LIÉ** : CUT ou AUTO d'un M/E lié part avec tous les M/E liés, sur la même image.
- **Sorties** : la rubrique Sorties montre celles du M/E du pupitre. Les DSK ne vont que sur le M/E 1.
  La forme des sorties (↻) choisit le M/E de chaque sortie.
- **Assistant** : nombre de M/E (↻), PVW et keyers de chaque M/E, M/E de chaque sortie. Le coût
  d'un M/E s'affiche quand il est mesuré.
- **Macros** : le champ `me` liste les M/E du mélangeur. `pgm_me`, `pvw_me` et `keyer_fill_me` prennent
  le programme d'un autre M/E. L'arbre de paramètres a un élément « M/E k » (transition, volet, durée)
  et « M/E k · Keyer n ».

## Plusieurs M/E : dans un seul mélangeur, ou des mélangeurs chaînés ?

Il y a deux façons d'avoir plusieurs bancs M/E :

- **plusieurs M/E dans un seul mélangeur** (jusqu'à 4) : un seul conteneur calcule tous les M/E ;
- **des mélangeurs chaînés** : un conteneur par M/E, la sortie de l'un entre comme source dans le suivant.

### Ce qu'on a mesuré

Mesures du 28/11/2026 sur dell-1, en 1080p50, mode tranche, mélangeur 0.23.73, trois mélangeurs à la suite.

| | Retard ajouté par mélangeur chaîné | Calcul du mélangeur suivant |
|---|---|---|
| Sans keyer à l'antenne | 0,7 à 1,4 ms (jusqu'à 2 ms) | environ +15 % |
| Avec un DSK linéaire à l'antenne | 2 à 4 ms (jusqu'à 6 ms) | **+50 à 65 %** par image |

Un mélangeur chaîné ne retarde **jamais** d'une image entière : il suit le précédent bande par bande, sur la même image. Mais avec des keyers à l'antenne, le mélangeur suivant reçoit des images qui arrivent par morceaux. Il calcule donc par petites bandes, ce qui lui coûte nettement plus cher.

Dans un seul mélangeur, un M/E utilisé par un autre est calculé juste avant, bande par bande, pendant que la bande est encore dans le cache du processeur. Il n'y a ni passage par le bus MXL ni attente entre M/E.

### Un seul mélangeur, quand…

- **des keyers sont à l'antenne** dans les M/E : on évite 2 à 4 ms par M/E et une bonne part du calcul en plus ;
- **les prises doivent partir ensemble** : plusieurs M/E LIÉS font leur CUT ou leur AUTO sur la **même image**, ce que deux conteneurs ne savent pas garantir. Chaque AUTO garde sa durée ;
- **un M/E en alimente un autre** (ré-entrée) : le tally suit automatiquement les sources à travers les M/E ;
- **les M/E partagent les mêmes entrées et le même format.**

### Des mélangeurs chaînés, quand…

- **les M/E tournent sur des machines différentes** : un conteneur vit sur un seul nœud ;
- **il faut les isoler** : deux productions indépendantes, ou un M/E de secours qui ne doit pas tomber avec l'autre. Dans un seul mélangeur, une panne arrête tous les M/E en même temps ;
- **le calcul ne tient pas dans un seul mélangeur** : tous les M/E partagent les 20 ms d'une image à 50p. Pour repère, sur un seul fil de calcul, un chroma + un DSK linéaire coûtent environ 12 ms, deux chroma environ 13,5 ms. Deux M/E chargés de chroma peuvent donc dépasser le budget ;
- **les M/E n'ont pas les mêmes entrées ou le même format** ;
- **les M/E sont légers**, sans keyer à l'antenne : le maillon coûte environ 1 ms, chaîner reste acceptable.

### À savoir

- Un M/E peut prendre le PGM de n'importe quel autre. Un choix qui créerait une boucle (M/E 1 → M/E 2 → M/E 1) est **refusé** au moment du clic.
- Les DSK sont communs au mélangeur et ne vont que sur les sorties du M/E 1.
- Changer le **nombre** de M/E redémarre le mélangeur (↻).
- Un keyer DVE dont la source est un autre M/E, et qui lit des lignes plus bas que la bande en cours (image réduite ou déplacée vers le haut), oblige à calculer ce M/E sur l'image entière avant lui. On reste sur la même image, mais le gain de cache est perdu sur ce chemin.
- Le premier mélangeur d'une chaîne a son propre retard, qui dépend de son **mode de latence** : environ 23 ms en `fixed_1` (par défaut), environ 6 ms en `fastest`. Ce retard ne vient pas du chaînage.

## Liens de bus et tables de substitution (0.23.77)

Une **table** appartient au mélangeur et porte un nom (« ISO », « Anglais »…) : des lignes
*source → remplaçante* (entrées, programmes « M/E k », noir), et ce qu'elle fait d'une source qu'elle ne
liste pas : **même source**, **ne bouge pas** ou **noir**.

Un **lien** relie un bus **meneur** à un bus **suiveur**, au travers d'une table (aucune = même source) :
PGM, PVW, fill et key de chaque keyer et de chaque DSK. Le suiveur change **sur la même image** que le
meneur. Un suiveur a un seul meneur ; les chaînes A → B → C sont permises ; une boucle est refusée à
l'enregistrement. Un choix à la main sur le suiveur tient jusqu'au prochain changement du meneur. Pour un
PGM qui suit un PGM, l'AUTO du meneur se règle par lien : **coupe à la fin**, ou **même transition**
(même départ, même durée, même image de fin ; la T-barre aussi). Le key qui suit le fill est un lien comme
un autre, avec une table de paires (« GFX 1 → GFX 1 K »).

Une **sortie** peut porter une table : dans **son** image seulement, tout ce que la table liste est remplacé
d'un coup — fond (les deux côtés d'une transition), fill et key des keyers et des DSK, et **dans les M/E
ré-entrés** (le M/E est alors recomposé pour cette sortie). Le pupitre ne bouge pas. Le tally de la
sortie compte les remplaçantes. Coût : une sortie dont la table change l'image est composée en plus
(`loop_timing.tables_ms`) ; une table qui ne change rien ne coûte rien.

Tout se règle dans **⚙ → Liens**, à chaud, et survit au redéploiement. En exploitation, la rangée d'un bus
suiveur porte la puce **LIEN ← M/E 1** : un appui coupe ou rétablit le lien (rétabli, le suiveur se
réaligne aussitôt).

Macros : activer / couper un lien, changer sa table, modifier une ligne de table, table d'une sortie, et
« au travers d'une table » sur PGM, PVW, fill de keyer ou de DSK (option `table`). États : `link.<n>.on`,
`link.<n>.table`. Entre deux mélangeurs, un déclencheur « quand le PGM de A change » lance sur B « PGM au
travers de la table ISO » : quelques dizaines de ms, pas la même image garantie.

## Keyer automatique selon la source (0.23.78)

Un keyer (de n'importe quel M/E) ou un DSK peut porter une **liste de sources** : quand la source du
**fond PGM** de son M/E change (le M/E 1 pour un DSK), il s'allume si la nouvelle source est cochée, s'éteint
sinon. C'est le **bus** qui compte, jamais la remplaçante d'une table de sortie ; un PGM suiveur d'un lien
qui change déclenche la règle de ses keyers.

- **CUT** : le keyer change sur la même image que le fond.
- **AUTO, T-barre** : le keyer part avec la transition, sur la même durée, en entrée comme en sortie (comme
  s'il était coché dans la transition). Déjà dans le bon état, rien ne bouge.
- **Geste à la main** (ON AIR, AUTO du keyer, le cocher dans la transition, TIE d'un DSK) : il tient jusqu'au
  prochain changement de source du fond, puis la règle reprend.
- Activer la règle ne bouge rien tout de suite : elle agit au prochain changement.

Réglage dans **⚙**, rubrique du keyer ou du DSK : **Actif** et les sources cochées, à chaud, persistés. Au
pupitre, la puce **AUTO** sous la durée de la couche dit que la règle est active (un appui la coupe ou la
rétablit). Liste vide ou règle coupée : comportement de 0.23.77.

Macros : activer / couper / basculer, ajouter ou retirer une source, poser la liste (« 0, 2, me2 »,
sources numérotées à partir de 0 comme sur PGM), option `me`. États : `me.<k>.keyer.<n>.auto`,
`me.1.dsk.<n>.auto`. Arbre de paramètres : « automatique » de chaque keyer et DSK.

## Onglet Réglages (0.23.80)

Troisième onglet, à côté d'**Exploitation** et d'**Entrées & délais** : tous les réglages en plein écran,
toujours au même endroit. À gauche, une colonne fixe de zones : un groupe par M/E (**TRANS**,
**KEY1**…), **Aval** (DSK), **Sorties** (une touche par sortie), **Tout le mélangeur** (liens et tables,
tally, **Structure ↻**, qui ouvre l'assistant). Un point rouge : à l'antenne ; un **A** : automatique
selon la source ; la touche ambre : la page affichée. À droite, la page de la zone, avec ce qu'elle
règle (« M/E 2 » ou « tout le mélangeur ») et son chemin (« M/E 1 › Keyer 1 »).

Ce sont les **mêmes** réglages que le panneau ⚙ de l'Exploitation (mêmes formulaires, mêmes gestes),
qui reste inchangé. **Suivre le pupitre** (coché par défaut, réglage de ce poste) : toucher un keyer,
la transition ou un DSK en Exploitation affiche sa page dans l'onglet. Changer de M/E dans l'onglet
ne change pas le M/E du pupitre.

## Diagnostic

- `GET :8082/preview.png` renvoie une image fixe du PGM courant — utile pour vérifier l'état
  d'antenne depuis un outil externe sans ouvrir le monitoring.
- `GET :8082/state` publie l'état complet : entrées PGM/PVW, transition en cours, état de chaque
  keyer (`keyers` : type, entrées, réglages, à l'antenne, en mouvement), chaque DSK (`dsks`, avec `tie`),
  overlay, cibles de
  transition courantes, et niveau de log.
- **Entrée morte** (flux introuvable, ou source dont le producteur n'écrit plus — sans signal) :
  le mélangeur la rouvre à intervalle croissant (2 s, 4 s, 8 s… jusqu'à 30 s) et repart de 2 s dès
  qu'elle écrit de nouveau ou qu'on la recâble. Le journal le dit une fois à la perte et une fois au
  retour, plus à chaque tentative. `dead_inputs` (numéros à partir de 1) et `dead_count` dans
  `/state` ; `dead_count` est un état de macro.
- **Temps perdu par la boucle** (`loop_timing`, sur `:8080` et dans `/state`) : pour chaque image,
  le temps mural de la composition, le temps CPU du fil, les attentes d'entrée et leur reste —
  `lost`, ce que la boucle a passé ni à calculer ni à attendre une entrée (GIL tenu par un autre fil,
  préemption) — en p50/p99/p99.9/max sur 60 s ; aussi le retard de réveil sur le créneau, le temps
  passé dans les noyaux C et celui des parties Python/numpy (keyers, masques de volet), les créneaux
  sautés, et les replis numpy d'un noyau C qui a refusé (`native.pgm.false`).
- **Fils de calcul des noyaux C** (`mvk_teams`, sur `:8080` et dans `/state`) : nombre de fils
  OpenMP effectif du PGM et du PVW, et d'où il vient (`source`). Défaut 1 (0.23.74) : mesuré sur
  dell-1 le 28/11/2026, la boucle PGM perd moins de temps avec 1 fil (p99.9 0,2 à 0,9 ms) qu'avec 3
  (environ 1,2 ms), et un fil tient la période en 1080p50 (chroma + DSK linear 11,9 ms). Ordre de
  priorité : variable d'environnement `BOBI_MVK_THREADS`, puis paramètre caché `mvk_threads`
  (0 = automatique), puis automatique (1). Lu au démarrage ; même nombre pour le PGM et le PVW
  (`per_team: false`) tant que le noyau C n'a qu'un compte global.

## Piloter depuis un outil externe

Un contrôleur de régie pilote le mélangeur par l'API de l'orchestrateur : jeton, adresse par
emplacement et flux d'état sont décrits dans l'Aide, article *Piloter depuis un outil externe*.
Les chemins ci-dessous se placent après l'adresse du mélangeur : `/api/instances/<identifiant>/plugin`
(ce conteneur) ou `/api/roles/<numéro>/plugin` (son emplacement). Les deux se copient dans
**Réglages du conteneur → Pilotage externe**.

| Ordre | Corps | Effet |
|---|---|---|
| `POST /pvw` | `{"input": 2}` | Entrée en preview (les entrées se comptent **à partir de 0**) |
| `POST /pgm` | `{"input": 0}` | Entrée au programme, sans transition |
| `POST /take` | `{}` ou `{"duration_ms": 0}` | AUTO à la durée par défaut ; `0` = CUT |
| `POST /mix` | `{"alpha": 0.4}` | Position de la T-bar, de 0 à 1 |
| `POST /targets` | `{"bgd": true, "keyer2": false}` | Ce que la prochaine transition emporte (fond, keyers) |

Avec plusieurs M/E, `"me": 2` dans le corps vise le M/E 2 (1 par défaut). Les autres ordres
(keyers, DSK, volets, sorties…) sont listés dans `control.endpoints` du `plugin.json`.

**L'état** se reçoit par `GET /events` (flux SSE, document complet à chaque changement) ; c'est
le même document que `GET /state`. Champs principaux : `pgm` et `pvw` (numéros d'entrée),
`transition` (`null` au repos, sinon `start`, `duration_ms`, `elapsed_ms`, `from_idx`, `to_idx`),
`manual_mix` (T-bar en cours), `transition_targets`, `keyers`, `dsks`, `outputs`.

## Notes

- La durée de dissolve par défaut et l'habillage (DSK 1) se règlent aussi à chaud (rubrique Composition) et sont persistés.
- Les états d'antenne (position T-bar, sélection, keyers, DSK, pages web) sont figés par image entière — jamais de trame « moitié cut ».
