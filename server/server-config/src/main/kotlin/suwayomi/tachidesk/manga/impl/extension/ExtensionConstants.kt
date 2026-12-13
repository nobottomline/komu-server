package suwayomi.tachidesk.manga.impl.extension

val repoMatchRegex =
    (
        "https:\\/\\/(?>www\\.|raw\\.)?(github|githubusercontent)\\.com" +
            "\\/([^\\/]+)\\/([^\\/]+)(?>(?>\\/tree|\\/blob|\\/raw)?(?>\\/refs\\/heads)?\\/([^\\/\\n]*))?(?>\\/([^\\/\\n]*\\.(?:json|pb))?)?"
    ).toRegex()
