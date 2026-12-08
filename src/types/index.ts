/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * index.ts: Barrel re-export for PrismCast type definitions.
 */

export type { BrowserConfig, ChannelsConfig, Config, HdhrConfig, HLSConfig, LoggingConfig, PathsConfig, PlaybackConfig, ProcessFieldReactivity,
  ReactivityClass, RecoveryConfig, ServerConfig, ServicesUpgradeState, StreamingConfig } from "./config.ts";
export { HTTP_LOG_LEVELS, PAGE_WAIT_LIMIT_MS, PROTOCOL_TIMEOUT_MS } from "./config.ts";
export { VIDEO_BITRATE_MODES } from "./config.shared.ts";
export type { CanonicalChannel, Channel, ChannelDefinition, ChannelDelta, ChannelIdentity, ChannelListingEntry, ChannelMap, ChannelServiceBinding,
  ChannelSourceChoice, CustomizableField, ResolvedChannel, ResolvedChannelMap, ServiceGroup, ServiceVariant, StoredChannel, StoredChannelMap,
  VariantChannel } from "./channels.ts";
export { CHANNEL_BINDING_KEYS, CHANNEL_IDENTITY_KEYS, DELTA_ELIGIBLE_BINDING_KEYS, DELTA_ELIGIBLE_IDENTITY_KEYS } from "./channels.ts";
export type { BuiltinDomainConfig, ChannelSelectionConfig, ChannelSelectionStrategy, DomainConfig, ProfileCategory, ProfileCategoryInfo, ProfilePicker,
  ProfileResolutionResult, ProfilesValidationResult, ResolvedSiteProfile, ServicePack, SiteProfile, UserProfilesFile, UserProfilesLoadResult } from "./profiles.ts";
export { PROFILE_CATEGORIES } from "./profiles.ts";
export type { CategoryResolution, CategoryResolutionConfig, CategoryResolutionFailure, CategoryResolutionSuccess, ChannelSelectionProfile, ChannelSelectorResult,
  ChannelStrategyEntry, ChannelStrategyHandler, ClickTarget, DocumentLoadBudget, GuideLineup, GuideRunOptions, PlaybackWall, ProviderModule, StrategyNavigator,
  TuneResult } from "./selection.ts";
export type { DiscoveredChannel } from "./selection.shared.ts";
export type { AskPage, AuthWallIndicators, AutomaticLoginRoute, ServiceAsk, SessionRenewalConfig, SignIn, SignInReading, SignInSteps, SignInSubject,
  TvProvider, TvProviderLink } from "./signIn.ts";
export type { LoginVerdict } from "./signIn.shared.ts";
export type { ChannelSortField, Nullable, SortDirection } from "./common.shared.ts";
export type { CaptureCodec, HealthStatus, MediaContainer, PixelSize, UrlValidationResult, VideoSelectorType, VideoState } from "./streaming.ts";
export type { StreamingMode } from "./streaming.shared.ts";
export { CAPTURE_BASELINE_CODEC, CAPTURE_SOURCE_UNAVAILABLE_MESSAGE, RECOGNIZED_CODECS, largerSize, pixelArea, sameSize } from "./streaming.ts";
export { SERVICE_ASKS, sameSignInSubject } from "./signIn.ts";
export { isChannelSelectionProfile } from "./selection.ts";
