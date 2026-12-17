package app.musicfetch.ui.session

import androidx.compose.animation.animateContentSize
import androidx.compose.animation.core.spring
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.ExperimentalLayoutApi
import androidx.compose.foundation.layout.FlowRow
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.itemsIndexed
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.Button
import androidx.compose.material3.FilledTonalIconButton
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.hapticfeedback.HapticFeedbackType
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.platform.LocalHapticFeedback
import androidx.compose.ui.res.painterResource
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.semantics.contentDescription
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.text.style.TextDirection
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import app.musicfetch.R
import app.musicfetch.core.Candidate
import app.musicfetch.core.SessionKind
import app.musicfetch.platform.GoogleSongSearch
import app.musicfetch.platform.ListenSource
import app.musicfetch.ui.AppIntents
import app.musicfetch.ui.common.PreviewPlayer
import app.musicfetch.ui.common.tag
import app.musicfetch.ui.components.Artwork
import app.musicfetch.ui.components.CandidateTierTag
import app.musicfetch.ui.components.ContourMark
import app.musicfetch.ui.components.ContourOverlay
import app.musicfetch.ui.components.FrozenTrace
import app.musicfetch.ui.navigation.LocalNavigator
import app.musicfetch.ui.listen.offersGoogle
import app.musicfetch.ui.listen.rememberGoogleSongSearch
import app.musicfetch.ui.navigation.LyricsRoute

/**
 * Ranked hum or lyric candidates (docs/design/DESIGN.md §6.4, Android). [listenAgain]: on the
 * Listen destination the "Listen again" dock replaces the bar's "Hum again".
 */
@OptIn(ExperimentalLayoutApi::class)
@Composable
internal fun CandidatesContent(view: SessionView.Candidates, viewModel: SessionViewModel, onBack: () -> Unit, listenAgain: Boolean) {
    val context = LocalContext.current
    val navigator = LocalNavigator.current
    val haptics = LocalHapticFeedback.current
    val preview by PreviewPlayer.state.collectAsStateWithLifecycle()
    DisposableEffect(Unit) { onDispose { PreviewPlayer.stop() } }
    var expanded by rememberSaveable(view.entry.id) { mutableIntStateOf(0) }
    val isHum = view.entry.kind == SessionKind.HUM || view.entry.kind == SessionKind.LISTEN
    val googleAvailable = rememberGoogleSongSearch()
    Scaffold(
        topBar = {
            BackBar(onBack, actions = {
                if (isHum && !listenAgain) {
                    TextButton(onClick = { AppIntents.listenNow(ListenSource.Hum, navigator) }, modifier = Modifier.tag("cand.humAgain")) {
                        Box(Modifier.size(18.dp), contentAlignment = Alignment.Center) {
                            ContourMark(MaterialTheme.colorScheme.primary, width = 18.dp, strokeWidth = 2.dp)
                        }
                        Spacer(Modifier.width(8.dp))
                        Text(stringResource(R.string.cand_hum_again))
                    }
                }
                // An unconfirmed guess isn't shared; it can be pinned and deleted.
                SessionActions(view.entry, viewModel, withShare = false)
            })
        },
        bottomBar = { if (listenAgain) ListenAgainDock() },
    ) { padding ->
        LazyColumn(
            Modifier.fillMaxSize(),
            contentPadding = PaddingValues(top = padding.calculateTopPadding(), bottom = padding.calculateBottomPadding() + 24.dp),
            verticalArrangement = Arrangement.spacedBy(8.dp),
        ) {
            val contour = view.humContour
            if (contour != null && contour.any { !it.isNaN() }) {
                item(key = "hum") {
                    Row(
                        verticalAlignment = Alignment.CenterVertically,
                        modifier = Modifier.fillMaxWidth().height(64.dp).padding(horizontal = 16.dp),
                    ) {
                        FrozenTrace(contour, MaterialTheme.colorScheme.primary, Modifier.weight(1f).height(48.dp))
                        Spacer(Modifier.width(12.dp))
                        Text(
                            stringResource(R.string.cand_your_hum, view.humSeconds),
                            style = MaterialTheme.typography.labelMedium,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                        )
                    }
                }
            }
            itemsIndexed(view.candidates, key = { _, c -> c.track.identityKey.ifEmpty { c.track.title + c.track.artist } }) { index, candidate ->
                CandidateCard(
                    candidate = candidate,
                    expanded = index == expanded,
                    playing = preview.url != null && preview.url == candidate.track.previewUrl,
                    onExpand = { expanded = index },
                    onPreview = { candidate.track.previewUrl?.let(PreviewPlayer::toggle) },
                    onConfirm = {
                        haptics.performHapticFeedback(HapticFeedbackType.Confirm)
                        PreviewPlayer.stop()
                        viewModel.confirm(candidate)
                    },
                    modifier = Modifier.padding(horizontal = 16.dp).animateItem().tag("cand.card.$index"),
                )
            }
            item(key = "footer") {
                // Wraps at large font sizes instead of running off a narrow screen.
                FlowRow(
                    itemVerticalAlignment = Alignment.CenterVertically,
                    modifier = Modifier.fillMaxWidth().padding(horizontal = 24.dp, vertical = 8.dp),
                ) {
                    Text(
                        stringResource(R.string.cand_not_here),
                        style = MaterialTheme.typography.bodyMedium,
                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                    )
                    TextButton(onClick = { navigator.push(LyricsRoute) }, modifier = Modifier.tag("cand.typeLyric")) {
                        Text(stringResource(R.string.action_type_lyric))
                    }
                    // Google's song search as a second opinion, unless the answer is Strong.
                    if (isHum && googleAvailable && offersGoogle(view.candidates)) {
                        TextButton(
                            onClick = {
                                // Google listens through the microphone: it must not hear our preview.
                                PreviewPlayer.stop()
                                GoogleSongSearch.open(context)
                            },
                            modifier = Modifier.tag("cand.tryGoogle"),
                        ) {
                            Text(stringResource(R.string.action_try_google))
                        }
                    }
                }
            }
        }
    }
}

@Composable
private fun CandidateCard(
    candidate: Candidate,
    expanded: Boolean,
    playing: Boolean,
    onExpand: () -> Unit,
    onPreview: () -> Unit,
    onConfirm: () -> Unit,
    modifier: Modifier = Modifier,
) {
    val colors = MaterialTheme.colorScheme
    val track = candidate.track
    val previewLabel = stringResource(if (playing) R.string.result_pause_preview else R.string.result_play_preview)
    Surface(
        onClick = onExpand,
        shape = RoundedCornerShape(16.dp),
        color = if (expanded) colors.surfaceContainer else colors.surfaceContainerLow,
        modifier = modifier.fillMaxWidth().animateContentSize(spring(0.8f, 380f)),
    ) {
        Column(Modifier.padding(12.dp)) {
            Row(verticalAlignment = Alignment.CenterVertically) {
                Artwork(track.artworkUrl, 56.dp, corner = 8.dp)
                Column(Modifier.weight(1f).padding(horizontal = 12.dp)) {
                    // Titles keep their own direction ("99 Luftballons" in a right-to-left UI).
                    Text(
                        track.title,
                        style = MaterialTheme.typography.titleMedium.copy(textDirection = TextDirection.Content),
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis,
                    )
                    Text(
                        track.artist,
                        style = MaterialTheme.typography.bodyMedium.copy(textDirection = TextDirection.Content),
                        color = colors.onSurfaceVariant,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis,
                    )
                }
                CandidateTierTag(candidate.tier)
                if (!expanded && track.previewUrl != null) {
                    IconButton(onClick = onPreview, modifier = Modifier.semantics { contentDescription = previewLabel }) {
                        Icon(painterResource(if (playing) R.drawable.ic_pause_filled else R.drawable.ic_play_arrow_filled), contentDescription = null)
                    }
                }
            }
            if (expanded) {
                val alignment = candidate.alignment
                if (alignment != null && alignment.query.isNotEmpty()) {
                    Spacer(Modifier.height(12.dp))
                    val overlayLabel = stringResource(R.string.cand_overlay_description, track.title)
                    ContourOverlay(
                        query = alignment.query,
                        reference = alignment.reference,
                        queryColor = colors.primary,
                        referenceColor = colors.outlineVariant,
                        modifier = Modifier.fillMaxWidth().height(96.dp).semantics { contentDescription = overlayLabel },
                    )
                    Spacer(Modifier.height(8.dp))
                    Row(verticalAlignment = Alignment.CenterVertically) {
                        Swatch(colors.primary)
                        Text(stringResource(R.string.cand_legend_you), style = MaterialTheme.typography.labelMedium, modifier = Modifier.padding(start = 6.dp, end = 16.dp))
                        Swatch(colors.outlineVariant)
                        Text(
                            track.title,
                            style = MaterialTheme.typography.labelMedium.copy(textDirection = TextDirection.Content),
                            maxLines = 1,
                            overflow = TextOverflow.Ellipsis,
                            modifier = Modifier.padding(start = 6.dp),
                        )
                    }
                }
                candidate.sources.firstNotNullOfOrNull { it.detail?.takeIf { d -> d.isNotBlank() } }?.let { detail ->
                    Spacer(Modifier.height(8.dp))
                    // Often a sung line, in the song's language and direction.
                    Text(
                        detail,
                        style = MaterialTheme.typography.bodySmall.copy(textDirection = TextDirection.Content),
                        color = colors.onSurfaceVariant,
                        maxLines = 2,
                        overflow = TextOverflow.Ellipsis,
                    )
                }
                Spacer(Modifier.height(12.dp))
                Row(verticalAlignment = Alignment.CenterVertically) {
                    if (track.previewUrl != null) {
                        FilledTonalIconButton(onClick = onPreview, modifier = Modifier.size(48.dp).semantics { contentDescription = previewLabel }) {
                            Icon(painterResource(if (playing) R.drawable.ic_pause_filled else R.drawable.ic_play_arrow_filled), contentDescription = null)
                        }
                    }
                    Spacer(Modifier.weight(1f))
                    Button(onClick = onConfirm, modifier = Modifier.heightIn(min = 48.dp).tag("cand.confirm")) {
                        Text(stringResource(R.string.cand_this_is_it))
                    }
                }
            }
        }
    }
}

@Composable
private fun Swatch(color: androidx.compose.ui.graphics.Color) {
    Box(Modifier.size(width = 14.dp, height = 4.dp).background(color, RoundedCornerShape(2.dp)))
}
