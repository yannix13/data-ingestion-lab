// Exemples réels tirés de data/capture.jsonl (M0), pseudonymisés : did remplacés par compte-A, B… ;
// textes masqués ; liens externes remplacés. Régénérer depuis data/exemples.json si besoin.
const EXEMPLES = {
  "post créé, simple": {
    "did": "did:plc:compte-A",
    "time_us": 1795846973753127,
    "cursor": 27727972074,
    "kind": "commit",
    "commit": {
      "rev": "3n3e2uiwwv72r",
      "operation": "create",
      "collection": "app.bsky.feed.post",
      "rkey": "3n3e2uimct22m",
      "record": {
        "$type": "app.bsky.feed.post",
        "createdAt": "2026-11-28T06:22:53.233Z",
        "langs": [
          "en"
        ],
        "text": "<text masqué : 121 caractères>"
      },
      "cid": "bafyreibsjfv7ki5bea52hxav6veqn3h2dmw2ixxfsejexgik7fpascfrqm"
    }
  },
  "post créé avec hashtag (facets)": {
    "did": "did:plc:compte-B",
    "time_us": 1795846973652788,
    "cursor": 27727972052,
    "kind": "commit",
    "commit": {
      "rev": "3n3e2uivuxx2y",
      "operation": "create",
      "collection": "app.bsky.feed.post",
      "rkey": "3n3e2uivo572y",
      "record": {
        "$type": "app.bsky.feed.post",
        "createdAt": "2026-11-28T06:22:53.316405+00:00",
        "embed": {
          "$type": "app.bsky.embed.external",
          "external": {
            "$type": "app.bsky.embed.external#external",
            "description": "<description masqué>",
            "thumb": {
              "$type": "blob",
              "mimeType": "image/jpeg",
              "ref": {
                "$link": "bafkreigzftaduwat6nhpm6gywklx7tfnfjllg7ekrpsnvxstiefgdis4vi"
              },
              "size": 176575
            },
            "title": "<title masqué>",
            "uri": "https://exemple.com/lien"
          }
        },
        "facets": [
          {
            "$type": "app.bsky.richtext.facet",
            "features": [
              {
                "$type": "app.bsky.richtext.facet#tag",
                "tag": "DLsite"
              }
            ],
            "index": {
              "$type": "app.bsky.richtext.facet#byteSlice",
              "byteEnd": 199,
              "byteStart": 192
            }
          },
          {
            "$type": "app.bsky.richtext.facet",
            "features": [
              {
                "$type": "app.bsky.richtext.facet#link",
                "uri": "https://exemple.com/lien"
              }
            ],
            "index": {
              "$type": "app.bsky.richtext.facet#byteSlice",
              "byteEnd": 277,
              "byteStart": 200
            }
          }
        ],
        "langs": [
          "en"
        ],
        "text": "<text masqué : 155 caractères>"
      },
      "cid": "bafyreibhh5kuw66lqc6zeueaxzwea6utzvepmtjt2wy6illwwyde7bdstu"
    }
  },
  "post créé en réponse (reply)": {
    "did": "did:plc:compte-C",
    "time_us": 1795846973652344,
    "cursor": 27727972042,
    "kind": "commit",
    "commit": {
      "rev": "3n3e2uigf6g2i",
      "operation": "create",
      "collection": "app.bsky.feed.post",
      "rkey": "3n3e2uhu7dk2w",
      "record": {
        "$type": "app.bsky.feed.post",
        "createdAt": "2026-11-28T06:22:52.446Z",
        "langs": [
          "en"
        ],
        "reply": {
          "parent": {
            "cid": "bafyreihy7onesda7xbs53iastresd5dk6rjbes6ni2w6i7otjtetyr4soy",
            "uri": "at://did:plc:compte-D/app.bsky.feed.post/3n3czwn5rgs2p"
          },
          "root": {
            "cid": "bafyreihy7onesda7xbs53iastresd5dk6rjbes6ni2w6i7otjtetyr4soy",
            "uri": "at://did:plc:compte-D/app.bsky.feed.post/3n3czwn5rgs2p"
          }
        },
        "text": "<text masqué : 54 caractères>"
      },
      "cid": "bafyreigao2zjon6gpxsngjin3ivk4ob5cebmu27lez32tu6jzid776jblu"
    }
  },
  "post créé avec image (embed)": {
    "did": "did:plc:compte-E",
    "time_us": 1795846974052819,
    "cursor": 27727972132,
    "kind": "commit",
    "commit": {
      "rev": "3n3e2uiksbd2r",
      "operation": "create",
      "collection": "app.bsky.feed.post",
      "rkey": "3n3e2uhdn2s2m",
      "record": {
        "$type": "app.bsky.feed.post",
        "createdAt": "2026-11-28T06:22:51.898Z",
        "embed": {
          "$type": "app.bsky.embed.images",
          "images": [
            {
              "alt": "",
              "aspectRatio": {
                "height": 584,
                "width": 552
              },
              "image": {
                "$type": "blob",
                "mimeType": "image/jpeg",
                "ref": {
                  "$link": "bafkreifingjkyn6igpxmy57vbj75vvz2kbnyoyykuz3i2jgihgwbvwmj7a"
                },
                "size": 86498
              }
            },
            {
              "alt": "",
              "aspectRatio": {
                "height": 590,
                "width": 590
              },
              "image": {
                "$type": "blob",
                "mimeType": "image/jpeg",
                "ref": {
                  "$link": "bafkreiguwjbzyge6y2hy6r74fry5xqzxjz7rjb3jlbyenxryjz5czzqehi"
                },
                "size": 146597
              }
            }
          ]
        },
        "langs": [
          "en"
        ],
        "text": "<text masqué : 0 caractères>"
      },
      "cid": "bafyreibtb5oynaefqbir6y3pnn5vjx4iqqjwrht4eukjhvcyusoppumtn4"
    }
  },
  "post supprimé": {
    "did": "did:plc:compte-F",
    "time_us": 1795846975353605,
    "cursor": 27727972677,
    "kind": "commit",
    "commit": {
      "rev": "222224a5xvn22",
      "operation": "delete",
      "collection": "app.bsky.feed.post",
      "rkey": "3n2shiunb6wy2"
    }
  },
  "like créé": {
    "did": "did:plc:compte-G",
    "time_us": 1795846973652354,
    "cursor": 27727972043,
    "kind": "commit",
    "commit": {
      "rev": "3n3e2uiiytv2m",
      "operation": "create",
      "collection": "app.bsky.feed.like",
      "rkey": "3n3e2uiiq2n2m",
      "record": {
        "$type": "app.bsky.feed.like",
        "createdAt": "2026-11-28T06:22:52.867Z",
        "subject": {
          "cid": "bafyreiaeeq4lqnnxtws6k5fjywotyhyy7x6t6cifkbuxsl4uxrkhnkzp74",
          "uri": "at://did:plc:compte-H/app.bsky.feed.post/3mqmiy7q5fc2j"
        }
      },
      "cid": "bafyreierjahqg2hypnug7gi2nso7ilzzo4kn4maupdncn3vlooiic26ykq"
    }
  },
  "like supprimé (unlike)": {
    "did": "did:plc:compte-I",
    "time_us": 1795846973652469,
    "cursor": 27727972046,
    "kind": "commit",
    "commit": {
      "rev": "3n3e2uiul6424",
      "operation": "delete",
      "collection": "app.bsky.feed.like",
      "rkey": "3n3e2uieqde24"
    }
  },
  "repost créé": {
    "did": "did:plc:compte-J",
    "time_us": 1795846973652306,
    "cursor": 27727972041,
    "kind": "commit",
    "commit": {
      "rev": "3n3e2uikunq2l",
      "operation": "create",
      "collection": "app.bsky.feed.repost",
      "rkey": "3n3e2uikjvy2l",
      "record": {
        "$type": "app.bsky.feed.repost",
        "createdAt": "2026-11-28T06:22:53.050Z",
        "subject": {
          "cid": "bafyreieupzpiwfgefzu5ryjnrbxtykwwqnkckauwwa2vgwc4fc5yjisama",
          "uri": "at://did:plc:compte-J/app.bsky.feed.post/3n3cgbpfkzk2u"
        },
        "via": {
          "cid": "bafyreiajc7qxhfoeeu3kaebclgn4xnt6nbmhftuxf6zmjfgomssvhuvw54",
          "uri": "at://did:plc:compte-J/app.bsky.feed.repost/3n3e2n2luxq2l"
        }
      },
      "cid": "bafyreiezw3djf2ztmpt2txdiiyq4fqbodo76udkp76z65h3i4wmen3exoi"
    }
  },
  "follow créé": {
    "did": "did:plc:compte-K",
    "time_us": 1795846973652923,
    "cursor": 27727972054,
    "kind": "commit",
    "commit": {
      "rev": "3n3e2uipiy32a",
      "operation": "create",
      "collection": "app.bsky.graph.follow",
      "rkey": "3n3e2uipb632a",
      "record": {
        "$type": "app.bsky.graph.follow",
        "createdAt": "2026-11-28T06:22:52.929032+00:00",
        "subject": "did:plc:compte-L"
      },
      "cid": "bafyreig2llkxqcr2nbegrje3assjhhffwzsheo2urxxwtfk22bdkglidc4"
    }
  },
  "block créé": {
    "did": "did:plc:compte-M",
    "time_us": 1795846973652948,
    "cursor": 27727972056,
    "kind": "commit",
    "commit": {
      "rev": "3n3e2uiovk32j",
      "operation": "create",
      "collection": "app.bsky.graph.block",
      "rkey": "3n3e2uioopd2j",
      "record": {
        "$type": "app.bsky.graph.block",
        "createdAt": "2026-11-28T06:22:53.253Z",
        "subject": "did:plc:compte-N"
      },
      "cid": "bafyreifgcybudra7pyx7fnflljny6x6vxzr7i7iqhzh7bo6xpugh7ytcvm"
    }
  },
  "profil modifié (update)": {
    "did": "did:plc:compte-O",
    "time_us": 1795846975652587,
    "cursor": 27727972787,
    "kind": "commit",
    "commit": {
      "rev": "3n3e2uk65kf2p",
      "operation": "update",
      "collection": "app.bsky.actor.profile",
      "rkey": "self",
      "record": {
        "$type": "app.bsky.actor.profile",
        "avatar": {
          "$type": "blob",
          "mimeType": "image/jpeg",
          "ref": {
            "$link": "bafkreiaziggvmxoodib3e2q7kkwtrulhpl2qcjuxgdqsebn3xukdc5osti"
          },
          "size": 31845
        },
        "createdAt": "2026-11-28T06:22:42.275Z",
        "displayName": "<displayName masqué : 0 caractères>"
      },
      "cid": "bafyreibmv2emwbk74oaheamyawm2tm4bljytvu5mzt2ltrkhpc3wgc5dqq"
    }
  },
  "identity": {
    "did": "did:plc:compte-P",
    "time_us": 1795846982452801,
    "cursor": 27727974628,
    "kind": "identity",
    "identity": {
      "did": "did:plc:compte-P",
      "seq": 35957759471,
      "time": "2026-11-28T06:23:02.351Z"
    }
  },
  "account": {
    "did": "did:plc:compte-Q",
    "time_us": 1795846981371946,
    "cursor": 27727974381,
    "kind": "account",
    "account": {
      "active": false,
      "did": "did:plc:compte-Q",
      "seq": 35957759201,
      "status": "takendown",
      "time": "2026-11-28T06:23:01.179Z"
    }
  }
};
